use crate::injector::instance_wrapper::InjectionToken;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommonEdgeMetadata {
    pub sourceModuleName: String,
    pub targetModuleName: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleToModuleEdgeMetadata {
    pub common: CommonEdgeMetadata,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InjectionType {
    Constructor,
    Property,
    Decorator,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyOrIndex {
    Key(String),
    Symbol(u64),
    Index(usize),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClassToClassEdgeMetadata {
    pub common: CommonEdgeMetadata,
    pub sourceClassName: String,
    pub targetClassName: String,
    pub sourceClassToken: InjectionToken,
    pub targetClassToken: InjectionToken,
    pub injectionType: InjectionType,
    pub keyOrIndex: Option<KeyOrIndex>,
    pub internal: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EdgeMetadata {
    ModuleToModule(ModuleToModuleEdgeMetadata),
    ClassToClass(Box<ClassToClassEdgeMetadata>),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub id: String,
    pub source: String,
    pub target: String,
    pub metadata: EdgeMetadata,
}
