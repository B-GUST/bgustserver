use anyhow::{Result, anyhow};
use aes_gcm::{
    aead::Aead,
    Aes256Gcm, Nonce, KeyInit
};
use jsonwebtoken::{decode, DecodingKey, Validation, Algorithm};
use serde::{Deserialize, Serialize};
use base64::{prelude::BASE64_STANDARD, Engine};
use rand::RngCore;

#[derive(Debug, Serialize, Deserialize, Clone)]
/// Claims JWT de autenticación del ecosistema (sujeto, cliente y proyecto).
pub struct Claims {
    pub sub: String,
    pub client_id: String,
    pub project_id: String,
    pub exp: usize,
}

/// Valida un token JWT usando una clave secreta HMAC-SHA256
pub fn validate_jwt(token: &str, secret: &str) -> Result<Claims> {
    let key = DecodingKey::from_secret(secret.as_bytes());
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = true;
    
    let token_data = decode::<Claims>(token, &key, &validation)
        .map_err(|e| anyhow!("Fallo en la validación de firma JWT: {}", e))?;
        
    Ok(token_data.claims)
}

/// Desencripta un payload cifrado con AES-256-GCM
pub fn decrypt_payload(ciphertext_b64: &str, key_hex: &str, nonce_hex: &str) -> Result<Vec<u8>> {
    // 1. Decodificar la clave de hexadecimal (32 bytes)
    let key_bytes = hex::decode(key_hex)
        .map_err(|e| anyhow!("Clave de encriptación hexadecimal inválida: {}", e))?;
    if key_bytes.len() != 32 {
        return Err(anyhow!("La clave AES-256 debe ser de 32 bytes (64 caracteres hex), longitud dada: {}", key_bytes.len()));
    }

    // 2. Decodificar el nonce de hexadecimal (12 bytes)
    let nonce_bytes = hex::decode(nonce_hex)
        .map_err(|e| anyhow!("Nonce hexadecimal inválido: {}", e))?;
    if nonce_bytes.len() != 12 {
        return Err(anyhow!("El nonce de AES-GCM debe ser de 12 bytes, longitud dada: {}", nonce_bytes.len()));
    }
    let nonce = Nonce::from_slice(&nonce_bytes);

    // 3. Decodificar el texto cifrado de Base64
    let ciphertext = BASE64_STANDARD.decode(ciphertext_b64)
        .map_err(|e| anyhow!("Ciphertext no está codificado correctamente en Base64: {}", e))?;

    // 4. Instanciar cifrador usando new_from_slice de KeyInit
    let cipher = Aes256Gcm::new_from_slice(&key_bytes)
        .map_err(|e| anyhow!("Error de inicialización de clave AES-GCM: {:?}", e))?;

    // 5. Desencriptar
    let plaintext = cipher.decrypt(nonce, ciphertext.as_slice())
        .map_err(|e| anyhow!("Error de autenticación AEAD / Desencriptación fallida: {:?}", e))?;

    Ok(plaintext)
}

/// Encripta un payload en texto plano usando AES-256-GCM y genera un nonce aleatorio
pub fn encrypt_payload(plaintext: &[u8], key_hex: &str) -> Result<(String, String)> {
    // 1. Decodificar clave
    let key_bytes = hex::decode(key_hex)
        .map_err(|e| anyhow!("Clave de encriptación hexadecimal inválida: {}", e))?;
    if key_bytes.len() != 32 {
        return Err(anyhow!("La clave AES-256 debe ser de 32 bytes"));
    }

    // 2. Generar un nonce criptográfico de 12 bytes seguro y aleatorio
    let mut nonce_bytes = [0u8; 12];
    let mut rng = rand::thread_rng();
    rng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);
    let nonce_hex = hex::encode(nonce_bytes);

    // 3. Instanciar cifrador usando new_from_slice de KeyInit
    let cipher = Aes256Gcm::new_from_slice(&key_bytes)
        .map_err(|e| anyhow!("Error de inicialización de clave AES-GCM: {:?}", e))?;

    // 4. Cifrar
    let ciphertext = cipher.encrypt(nonce, plaintext)
        .map_err(|e| anyhow!("Error de cifrado AES-GCM: {:?}", e))?;

    // 5. Codificar a Base64
    let ciphertext_b64 = BASE64_STANDARD.encode(ciphertext);

    Ok((ciphertext_b64, nonce_hex))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};

    const TEST_KEY_HEX: &str =
        "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";

    #[test]
    fn aes_gcm_roundtrip_recovers_plaintext() {
        let plaintext = br#"{"algorithm":"SentimentAnalysis","data":{"text":"hola"}}"#;
        let (ciphertext_b64, nonce_hex) = encrypt_payload(plaintext, TEST_KEY_HEX).unwrap();

        assert_ne!(ciphertext_b64, BASE64_STANDARD.encode(plaintext));
        assert_ne!(nonce_hex, "000000000000000000000000");

        let decrypted = decrypt_payload(&ciphertext_b64, TEST_KEY_HEX, &nonce_hex).unwrap();
        assert_eq!(decrypted, plaintext.to_vec());
    }

    #[test]
    fn aes_gcm_rejects_invalid_key() {
        // Clave de longitud incorrecta (deben ser 32 bytes).
        assert!(encrypt_payload(b"payload", "00112233").is_err());
        assert!(decrypt_payload("AAAA", "00112233", "000000000000000000000000").is_err());
    }

    #[test]
    fn aes_gcm_rejects_invalid_nonce() {
        let (ciphertext_b64, _) = encrypt_payload(b"payload", TEST_KEY_HEX).unwrap();

        // Nonce con longitud distinta de 12 bytes.
        assert!(decrypt_payload(&ciphertext_b64, TEST_KEY_HEX, "00112233").is_err());
        // Nonce no hexadecimal.
        assert!(decrypt_payload(&ciphertext_b64, TEST_KEY_HEX, "zzzzzzzzzzzz").is_err());
    }

    #[test]
    fn aes_gcm_rejects_tampered_ciphertext() {
        let (ciphertext_b64, nonce_hex) = encrypt_payload(b"payload", TEST_KEY_HEX).unwrap();

        let mut bytes = BASE64_STANDARD.decode(&ciphertext_b64).unwrap();
        bytes[0] ^= 0xff;
        let tampered = BASE64_STANDARD.encode(bytes);

        assert!(decrypt_payload(&tampered, TEST_KEY_HEX, &nonce_hex).is_err());
    }

    #[test]
    fn jwt_validation_accepts_valid_token_and_rejects_invalid_ones() {
        let signing_key = "unit-test-hmac-key";
        let claims = Claims {
            sub: "user-1".to_string(),
            client_id: "client-1".to_string(),
            project_id: "project-1".to_string(),
            exp: 10_000_000_000,
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(signing_key.as_bytes()),
        )
        .unwrap();

        let decoded = validate_jwt(&token, signing_key).unwrap();
        assert_eq!(decoded.client_id, "client-1");
        assert_eq!(decoded.project_id, "project-1");

        // Firma distinta, token corrupto y token expirado no deben validar.
        assert!(validate_jwt(&token, "another-signing-key").is_err());
        assert!(validate_jwt("not-a-jwt", signing_key).is_err());

        let expired = Claims {
            exp: 1,
            ..claims.clone()
        };
        let expired_token = encode(
            &Header::default(),
            &expired,
            &EncodingKey::from_secret(signing_key.as_bytes()),
        )
        .unwrap();
        assert!(validate_jwt(&expired_token, signing_key).is_err());
    }
}
