use petgraph::graph::{DiGraph, NodeIndex};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum TaskStatus {
    Pending,
    Running,
    Success,
    Failed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TaskType {
    Crawl,
    Down,
    Train,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub name: String,
    pub task_type: TaskType,
    pub status: TaskStatus,
    pub data_pointer: Option<String>, // URL de MinIO/LakeFS
}

pub struct Workflow {
    pub graph: DiGraph<Task, ()>,
    pub node_map: HashMap<Uuid, NodeIndex>,
}

impl Workflow {
    pub fn new() -> Self {
        Self {
            graph: DiGraph::new(),
            node_map: HashMap::new(),
        }
    }

    pub fn add_task(&mut self, name: &str, task_type: TaskType) -> Uuid {
        let task = Task {
            id: Uuid::new_v4(),
            name: name.to_string(),
            task_type,
            status: TaskStatus::Pending,
            data_pointer: None,
        };
        let id = task.id;
        let index = self.graph.add_node(task);
        self.node_map.insert(id, index);
        id
    }

    pub fn add_dependency(&mut self, parent_id: Uuid, child_id: Uuid) {
        let parent_idx = self.node_map.get(&parent_id).unwrap();
        let child_idx = self.node_map.get(&child_id).unwrap();
        self.graph.add_edge(*parent_idx, *child_idx, ());
    }
}
