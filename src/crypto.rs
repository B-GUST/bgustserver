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
