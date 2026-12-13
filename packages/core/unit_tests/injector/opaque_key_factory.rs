use crate::injector::opaque_key_factory::{
    by_reference_module_opaque_key_factory::{
        ByReferenceModuleOpaqueKeyFactory, KeyGenerationStrategy,
    },
    deep_hashed_module_opaque_key_factory::DeepHashedModuleOpaqueKeyFactory,
    interfaces::module_opaque_key_factory_interface::ModuleOpaqueKeyFactory,
};
use crate::interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata};
use std::sync::Arc;
#[derive(Default)]
struct Parent;
#[derive(Default)]
struct Child;
fn by_reference_static(strategy: KeyGenerationStrategy) {
    let factory = ByReferenceModuleOpaqueKeyFactory::new(strategy);
    let first = ModuleMetadata::new::<Parent>("SameName");
    let same = ModuleMetadata::new::<Parent>("SameName");
    let other = ModuleMetadata::new::<Child>("SameName");
    let token = factory.createForStatic(&first);
    assert_eq!(token, factory.createForStatic(&same));
    assert_ne!(token, factory.createForStatic(&other));
    assert_eq!(token, factory.createForStatic(&first));
}
fn by_reference_dynamic(strategy: KeyGenerationStrategy) {
    let factory = ByReferenceModuleOpaqueKeyFactory::new(strategy);
    let mut metadata = ModuleMetadata::new::<Parent>("Dynamic");
    metadata.dynamicFingerprint = Some("providers:[value=1]".into());
    let ModuleDefinition::Dynamic(first) = ModuleDefinition::dynamic_module(metadata.clone())
    else {
        unreachable!()
    };
    let ModuleDefinition::Dynamic(other) = ModuleDefinition::dynamic_module(metadata) else {
        unreachable!()
    };
    let token = factory.createForDynamic(&first);
    assert_eq!(token, factory.createForDynamic(&first.clone()));
    assert_ne!(token, factory.createForDynamic(&other));
    assert_ne!(token, factory.createForStatic(&first));
}
#[test]
fn random_static_identity_is_type_specific() {
    by_reference_static(KeyGenerationStrategy::Random);
}
#[test]
fn shallow_static_identity_is_type_specific() {
    by_reference_static(KeyGenerationStrategy::Shallow);
}
#[test]
fn random_dynamic_identity_is_reference_specific() {
    by_reference_dynamic(KeyGenerationStrategy::Random);
}
#[test]
fn shallow_dynamic_identity_is_reference_specific() {
    by_reference_dynamic(KeyGenerationStrategy::Shallow);
}
#[test]
fn deep_hash_static_is_stable_and_type_specific() {
    let factory = DeepHashedModuleOpaqueKeyFactory::new();
    let first = ModuleMetadata::new::<Parent>("SameName");
    let second = ModuleMetadata::new::<Child>("SameName");
    assert_eq!(
        factory.createForStatic(&first),
        factory.createForStatic(&first)
    );
    assert_ne!(
        factory.createForStatic(&first),
        factory.createForStatic(&second)
    );
    assert_eq!(factory.getModuleName(&first), "SameName");
}
#[test]
fn deep_hash_explicit_fingerprint_matches_equal_and_distinguishes_changed_values() {
    let factory = DeepHashedModuleOpaqueKeyFactory::new();
    let mut first = ModuleMetadata::new::<Parent>("Parent");
    first.dynamicFingerprint = Some("limit=10".into());
    let mut other = ModuleMetadata::new::<Parent>("Parent");
    other.dynamicFingerprint = first.dynamicFingerprint.clone();
    assert_eq!(
        factory.createForDynamic(&first),
        factory.createForDynamic(&other)
    );
    other.dynamicFingerprint = Some("limit=1000".into());
    assert_ne!(
        factory.createForDynamic(&first),
        factory.createForDynamic(&other)
    );
}
#[test]
fn deep_hash_opaque_data_falls_back_to_identity() {
    let factory = DeepHashedModuleOpaqueKeyFactory::new();
    let mut first = ModuleMetadata::new::<Parent>("SameName");
    let mut same_type = ModuleMetadata::new::<Parent>("SameName");
    for m in [&mut first, &mut same_type] {
        m.providers.push(crate::interfaces::NativeProvider::value("unknown".into(), "unknown", Arc::new(Parent)));
    }
    let other = ModuleMetadata::new::<Child>("SameName");
    let token = factory.createForDynamic(&first);
    assert_eq!(token, factory.createForDynamic(&first.clone()));
    assert_ne!(token, factory.createForDynamic(&same_type));
    assert_ne!(token, factory.createForDynamic(&other));
    assert!(factory.getStringifiedOpaqueToken(&first).is_none());
}
#[test]
fn concurrent_opaque_keys_are_stable_for_one_identity() {
    let factories: Vec<Arc<dyn ModuleOpaqueKeyFactory>> = vec![
        Arc::new(ByReferenceModuleOpaqueKeyFactory::default()),
        Arc::new(ByReferenceModuleOpaqueKeyFactory::new(
            KeyGenerationStrategy::Shallow,
        )),
        Arc::new(DeepHashedModuleOpaqueKeyFactory::new()),
    ];
    let metadata = ModuleMetadata::new::<Parent>("Parent");
    for factory in factories {
        let expected = factory.createForDynamic(&metadata);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let f = factory.clone();
                let m = &metadata;
                let expected = &expected;
                scope.spawn(move || {
                    for _ in 0..100 {
                        assert_eq!(&f.createForDynamic(m), expected);
                    }
                });
            }
        });
    }
}

#[test]
fn reference_tokens_have_random_prefix_and_shallow_fingerprint_suffix() {
    let random = ByReferenceModuleOpaqueKeyFactory::default();
    let shallow = ByReferenceModuleOpaqueKeyFactory::new(KeyGenerationStrategy::Shallow);
    let mut first = ModuleMetadata::new::<Parent>("SameName");
    first.dynamicFingerprint = Some("limit=7".into());
    let mut second = ModuleMetadata::new::<Parent>("SameName");
    second.dynamicFingerprint = first.dynamicFingerprint.clone();
    let mut third = ModuleMetadata::new::<Parent>("SameName");
    third.dynamicFingerprint = Some("limit=8".into());
    let random_token = random.createForStatic(&first);
    assert_eq!(random_token.len(), 21);
    assert!(random_token.bytes().all(|b| b.is_ascii_hexdigit()));
    let a = shallow.createForDynamic(&first);
    let b = shallow.createForDynamic(&second);
    let c = shallow.createForDynamic(&third);
    let suffix = |s: &str| s.split_once(':').unwrap().1.to_owned();
    assert_ne!(a, b);
    assert_eq!(suffix(&a), suffix(&b));
    assert_ne!(suffix(&a), suffix(&c));
    assert_eq!(suffix(&a).len(), 64);
    let static_token = shallow.createForStatic(&first);
    assert_eq!(static_token, shallow.createForStatic(&third));
    assert_ne!(
        suffix(&static_token),
        suffix(&shallow.createForStatic(&ModuleMetadata::new::<Child>("SameName")))
    );
}
#[test]
fn deep_hash_domains_and_canonical_fingerprint_preserve_exact_bytes() {
    let factory = DeepHashedModuleOpaqueKeyFactory::new();
    let mut first = ModuleMetadata::new::<Parent>("A:3:B");
    let mut second = ModuleMetadata::new::<Parent>("A");
    let base = factory.createForStatic(&first);
    let fallback = factory.createForDynamic(&first);
    first.dynamicFingerprint = Some("".into());
    second.dynamicFingerprint = Some("3:B:0:".into());
    let empty = factory.createForDynamic(&first);
    assert_ne!(base, fallback);
    assert_ne!(base, empty);
    assert_ne!(fallback, empty);
    assert_ne!(empty, factory.createForDynamic(&second));
    assert!(
        factory
            .getStringifiedOpaqueToken(&first)
            .unwrap()
            .ends_with(r#""fingerprint":""}}"#)
    );
    let mut tokens = std::collections::HashSet::new();
    // Canonical fingerprints are explicit; typed opaque payloads, closures and
    // collection encodings must be provided by the application, not reflected.
    for fp in [
        "u128:340282366920938463463374607431768211455",
        "u128:340282366920938463463374607431768211454",
        "map:[(x,1)]",
        "set:[x,1]",
        "regex:x/i",
        "symbol:x",
        "type:class:x",
        "fn:x",
        "文字:🦀",
    ] {
        first.dynamicFingerprint = Some(fp.into());
        let encoded = factory.getStringifiedOpaqueToken(&first).unwrap();
        assert_eq!(serde_json::from_str::<serde_json::Value>(&encoded).unwrap()["dynamic"]["fingerprint"],fp);
        assert_eq!(factory.createForDynamic(&first).len(), 64);
        assert!(tokens.insert(factory.createForDynamic(&first)));
    }
    assert_eq!(factory.getModuleId(&first), factory.getModuleId(&second));
    assert_ne!(
        factory.getModuleId(&first),
        factory.getModuleId(&ModuleMetadata::new::<Child>("A"))
    );
}
#[test]
fn sha256_matches_known_vectors_and_padding_boundaries() {
    use crate::injector::opaque_key_factory::deep_hashed_module_opaque_key_factory::sha256;
    assert_eq!(
        sha256(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        sha256(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
    assert_eq!(
        sha256(&vec![b'a'; 1_000_000]),
        "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
    );
}

#[test]
fn deep_hash_tracks_typed_options_without_manual_fingerprint() {
    let factory = DeepHashedModuleOpaqueKeyFactory::new();
    let make = |v: u32| {
        let mut m = ModuleMetadata::new::<Parent>("Parent");
        m.providers.push(crate::interfaces::NativeProvider::value("limit".into(), "limit", Arc::new(v)));
        m
    };
    let a = make(7);
    let b = make(7);
    assert_eq!(factory.createForDynamic(&a), factory.createForDynamic(&b));
    assert_ne!(factory.createForDynamic(&a), factory.createForDynamic(&make(8)));
    let mut c = make(7);
    c.global = true;
    assert_ne!(factory.createForDynamic(&a), factory.createForDynamic(&c));
}

#[test]
fn tagged_options_do_not_collapse_collections_or_bigints() {
    use crate::injector::opaque_key_factory::deep_hashed_module_opaque_key_factory::OpaqueValue as V;
    let replace = DeepHashedModuleOpaqueKeyFactory::replacer;
    let options = replace(V::Object(vec![
        ("map".into(), V::Map(vec![(V::Symbol("x".into()), V::BigInt(-1))])),
        ("set".into(), V::Set(vec![V::UnsignedBigInt(u128::MAX)])),
        ("pattern".into(), V::RegExp("/ab/i".into())),
        ("factory".into(), V::Function("build".into())),
    ]));
    assert_eq!(options["map"]["Map"][0][0], "Symbol(x)");
    assert_eq!(options["map"]["Map"][0][1]["BigInt"], "-1");
    assert_eq!(options["set"]["Set"][0]["BigInt"], u128::MAX.to_string());
    assert_eq!(options["pattern"]["RegExp"], "/ab/i");
    assert_eq!(options["factory"], "build");
}

#[test]
fn opaque_factories_keep_identity_name_and_hash_domains() {
    let m = ModuleMetadata::new::<Parent>("Common");
    let other = ModuleMetadata::new::<Child>("Common");
    let deep = DeepHashedModuleOpaqueKeyFactory::new();
    assert_eq!(deep.getModuleName(&m), "Common");
    assert_eq!(deep.getModuleId(&m), deep.getModuleId(&m.clone()));
    assert_ne!(deep.getModuleId(&m), deep.getModuleId(&other));
    let random = ByReferenceModuleOpaqueKeyFactory::default();
    let id = random.createForStatic(&m);
    assert_eq!(id.len(), 21);
    assert_eq!(id, random.createForStatic(&m));
    let shallow = ByReferenceModuleOpaqueKeyFactory::new(KeyGenerationStrategy::Shallow);
    let token = shallow.createForStatic(&m);
    let (prefix, digest) = token.split_once(':').unwrap();
    assert_eq!(prefix.len(), 21);
    assert_eq!(digest.len(), 64);
    assert_eq!(deep.createForStatic(&m).len(), 64);
}
