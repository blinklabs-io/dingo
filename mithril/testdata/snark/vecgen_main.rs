// Reference vector generator for the Go Mithril SNARK signer.
// Builds against mithril-stm / mithril-common at Mithril release 2650.0.
use group::GroupEncoding;
use midnight_circuits::{
    ecc::{hash_to_curve::HashToCurveGadget, native::EccChip},
    hash::poseidon::PoseidonChip,
    instructions::{hash::HashCPU, HashToCurveCPU},
    types::AssignedNative,
};
use midnight_curves::{Fq as JubjubBase, JubjubExtended};
use mithril_common::crypto_helper::{
    ProtocolAggregateVerificationKeyForSnark, ProtocolKey, ProtocolSignerProofOfBoundPossessionForSnark,
    ProtocolSignerVerificationKeyForSnark,
};
use mithril_common::entities::{ProtocolMessage, ProtocolMessageHashScheme, ProtocolMessagePartKey};
use mithril_stm::{
    BaseFieldElement, Clerk, Initializer, KeyRegistration, MithrilMembershipDigest, Parameters,
    SchnorrSigningKey, SchnorrVerificationKey,
};
use rand_chacha::ChaCha20Rng;
use rand_core::SeedableRng;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

type D = MithrilMembershipDigest;
type HtC = HashToCurveGadget<
    JubjubBase,
    JubjubExtended,
    AssignedNative<JubjubBase>,
    PoseidonChip<JubjubBase>,
    EccChip<JubjubExtended>,
>;

fn fq(n: u64) -> JubjubBase {
    JubjubBase::from(n)
}
fn fq_hex(x: &JubjubBase) -> String {
    hex::encode(x.to_bytes_le())
}
fn fq_from_bytes(b: &[u8; 32]) -> JubjubBase {
    JubjubBase::from_raw([
        u64::from_le_bytes(b[0..8].try_into().unwrap()),
        u64::from_le_bytes(b[8..16].try_into().unwrap()),
        u64::from_le_bytes(b[16..24].try_into().unwrap()),
        u64::from_le_bytes(b[24..32].try_into().unwrap()),
    ])
}

fn main() {
    let mut out = serde_json::Map::new();

    // Poseidon over the BLS12-381 scalar field.
    let mut poseidon = vec![];
    for n in [0usize, 1, 2, 3, 4, 5, 7] {
        let inp: Vec<JubjubBase> = (0..n).map(|i| fq(i as u64 * 1000 + 7)).collect();
        poseidon.push(json!({
            "inputs": inp.iter().map(fq_hex).collect::<Vec<_>>(),
            "digest": fq_hex(&PoseidonChip::<JubjubBase>::hash(&inp)),
        }));
    }
    out.insert("poseidon".into(), Value::Array(poseidon));

    // Hash to curve.
    let mut h2c = vec![];
    for n in [1usize, 2, 3] {
        let inp: Vec<JubjubBase> = (0..n).map(|i| fq(i as u64 + 1)).collect();
        let p = JubjubExtended::from(HtC::hash_to_curve(&inp));
        h2c.push(json!({
            "inputs": inp.iter().map(fq_hex).collect::<Vec<_>>(),
            "point": hex::encode(GroupEncoding::to_bytes(&p)),
        }));
    }
    out.insert("hash_to_curve".into(), Value::Array(h2c));

    // Snark message from a root and a hex message hash.
    let msg_hex = "8a3f0c52b1d94e77a0c6f5e2d38b19a4c7e05f6a2b83d91c4e7a05b6c3d2f180";
    let msg_bytes: [u8; 32] = hex::decode(msg_hex).unwrap().try_into().unwrap();
    out.insert(
        "message_collision_resistant".into(),
        json!({
            "message": msg_hex,
            "element": serde_json::to_value(BaseFieldElement::from_message_collision_resistant(&msg_bytes)).unwrap(),
        }),
    );

    // Keys and registrations.
    let phi_cases = [0.2f64, 0.65, 1.0];
    let mut registrations = vec![];
    for (ci, phi_f) in phi_cases.iter().enumerate() {
        let params = Parameters { m: 20, k: 5, phi_f: *phi_f };
        let stakes = [100u64, 250, 250, 7, 1000];
        let mut inits = vec![];
        let mut reg = KeyRegistration::initialize();
        for (i, st) in stakes.iter().enumerate() {
            let mut rng = ChaCha20Rng::from_seed([(ci * 16 + i + 1) as u8; 32]);
            let init = Initializer::new(params, *st, &mut rng);
            reg.register(
                *st,
                &init.bls_verification_key_proof_of_possession,
                init.schnorr_verification_key,
            )
            .unwrap();
            inits.push(init);
        }
        let closed = reg.close_registration(&params).unwrap();
        let clerk = Clerk::<D>::new_clerk_from_closed_key_registration(&params, &closed);
        let avk = clerk.compute_aggregate_verification_key();
        let snark_avk = avk.to_snark_aggregate_verification_key().unwrap();
        let avk_hex = ProtocolKey::new(snark_avk.to_owned()).to_bytes_hex().unwrap();
        let _ = ProtocolAggregateVerificationKeyForSnark::new(snark_avk.to_owned());

        let mut signers = vec![];
        for (i, init) in inits.iter().enumerate() {
            let sk = init.schnorr_signing_key.clone().unwrap();
            let vk = init.schnorr_verification_key.unwrap();
            let signer = init.clone().try_create_signer::<D>(&closed).unwrap();
            let target = signer.get_lottery_target_value().unwrap();
            // Signing may legitimately lose the snark lottery; try several messages.
            let mut sigs = vec![];
            for mi in 0..4u8 {
                let m = hex::encode(Sha256::digest([ci as u8, i as u8, mi]));
                let sig = signer.sign(m.as_bytes());
                let legacy = sig.as_ref().map(|s| {
                    let v = serde_json::to_value(s).unwrap();
                    let bytes_of = |x: &Value| -> Vec<u8> {
                        x.as_array().unwrap().iter().map(|n| n.as_u64().unwrap() as u8).collect()
                    };
                    let mut b = vec![];
                    let idx = v["indexes"].as_array().unwrap();
                    b.extend((idx.len() as u64).to_be_bytes());
                    for i in idx { b.extend(i.as_u64().unwrap().to_be_bytes()); }
                    b.extend(bytes_of(&v["sigma"]));
                    b.extend(v["signer_index"].as_u64().unwrap().to_be_bytes());
                    if let Some(sn) = v.get("snark_signature") {
                        let sc = &sn["schnorr_signature"];
                        b.extend(bytes_of(&sc["commitment_point"]));
                        b.extend(bytes_of(&sc["response"]));
                        b.extend(bytes_of(&sc["challenge"]));
                        let si = sn["indices"].as_array().unwrap();
                        b.extend((si.len() as u64).to_be_bytes());
                        for i in si { b.extend(i.as_u64().unwrap().to_be_bytes()); }
                        b.extend(sn["snark_signer_index"].as_u64().unwrap().to_be_bytes());
                    }
                    let parsed = mithril_stm::SingleSignature::from_bytes::<D>(&b).unwrap();
                    assert_eq!(serde_json::to_value(&parsed).unwrap(), v, "legacy layout round trip");
                    hex::encode(b)
                });
                sigs.push(json!({
                    "legacy_hex": legacy,
                    "message": m,
                    "signature_json": sig.as_ref().map(|s| serde_json::to_value(s).unwrap()),
                    "snark_signer_index": sig.as_ref().and_then(|s| s.get_snark_signer_index()),
                    "concatenation_indexes": sig.as_ref().map(|s| s.get_concatenation_signature_indices()),
                }));
            }
            signers.push(json!({
                "stake": stakes[i],
                "bls_vk_pop": hex::encode(init.bls_verification_key_proof_of_possession.to_canonical_bytes()),
                "snark_signing_key": hex::encode(sk.to_canonical_bytes()),
                "snark_vk_canonical": hex::encode(vk.to_canonical_bytes()),
                "snark_vk_json": serde_json::to_value(vk).unwrap(),
                "snark_vk_json_hex": ProtocolSignerVerificationKeyForSnark::new(vk).to_json_hex().unwrap(),
                "lottery_target": serde_json::to_value(target).unwrap(),
                "signatures": sigs,
            }));
        }
        registrations.push(json!({
            "phi_f": phi_f, "m": params.m, "k": params.k,
            "snark_avk_hex": avk_hex,
            "signers": signers,
        }));
    }
    out.insert("registrations".into(), Value::Array(registrations));

    // Schnorr signatures with a fixed seed: unique, standard, proof of bound possession.
    let mut rng = ChaCha20Rng::from_seed([9u8; 32]);
    let sk = SchnorrSigningKey::generate(&mut rng);
    let vk = SchnorrVerificationKey::new_from_signing_key(sk.clone());
    let root = fq_from_bytes(&[3u8; 32]);
    let m2 = BaseFieldElement::from_message_collision_resistant(&msg_bytes);
    let msg = [BaseFieldElement::from_raw(&root.to_bytes_le()).unwrap(), m2];
    let unique = sk.sign_unique(&msg, &mut rng).unwrap();
    let standard = sk.sign_standard(&msg, &mut rng).unwrap();
    let prefix: [u8; 32] = {
        let mut h = Sha256::new();
        h.update(1234u64.to_be_bytes());
        h.update(77u64.to_be_bytes());
        h.update([5u8; 28]);
        h.finalize().into()
    };
    let pobp = sk.create_proof_of_bound_possession(&prefix, &mut rng).unwrap();
    out.insert(
        "schnorr".into(),
        json!({
            "signing_key": hex::encode(sk.to_canonical_bytes()),
            "vk_canonical": hex::encode(vk.to_canonical_bytes()),
            "vk_json_hex": ProtocolSignerVerificationKeyForSnark::new(vk).to_json_hex().unwrap(),
            "msg_root": fq_hex(&root),
            "msg_message": msg_hex,
            "unique_signature": hex::encode(unique.to_canonical_bytes()),
            "standard_signature": hex::encode(standard.to_canonical_bytes()),
            "pobp_prefix": hex::encode(prefix),
            "pobp_stake": 1234, "pobp_epoch": 77, "pobp_pool": hex::encode([5u8; 28]),
            "pobp_hex": ProtocolSignerProofOfBoundPossessionForSnark::new(pobp).to_bytes_hex().unwrap(),
        }),
    );

    // Rigid protocol message hash with the snark AVK of the first registration.
    let snark_avk_hex = out["registrations"][0]["snark_avk_hex"].as_str().unwrap().to_string();
    let mut pm = ProtocolMessage::new();
    pm.set_message_part(ProtocolMessagePartKey::NextAggregateVerificationKey, "aa".into());
    pm.set_message_part(ProtocolMessagePartKey::NextSnarkAggregateVerificationKey, snark_avk_hex.clone());
    pm.set_message_part(
        ProtocolMessagePartKey::NextProtocolParameters,
        "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20".into(),
    );
    pm.set_message_part(ProtocolMessagePartKey::CurrentEpoch, "512".into());
    pm.hash_scheme = ProtocolMessageHashScheme::Rigid;
    out.insert(
        "rigid_hash".into(),
        json!({
            "next_aggregate_verification_key": "aa",
            "next_aggregate_verification_key_snark": snark_avk_hex,
            "next_protocol_parameters": "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
            "current_epoch": "512",
            "hash": pm.compute_hash(),
        }),
    );
    println!("{}", serde_json::to_string_pretty(&Value::Object(out)).unwrap());
}
