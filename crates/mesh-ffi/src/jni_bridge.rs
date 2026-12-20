use crate::MeshBridge;
use jni::objects::{JClass, JString};
use jni::sys::{jint, jstring};
use jni::JNIEnv;

fn get_str(env: &mut JNIEnv, input: JString) -> String {
    env.get_string(&input)
        .map(|s| s.into())
        .unwrap_or_default()
}

fn to_jstring(env: &JNIEnv, value: String) -> jstring {
    env.new_string(value)
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeStartNode(
    mut env: JNIEnv,
    _class: JClass,
    device_name: JString,
    data_dir: JString,
    receive_dir: JString,
    share_dir: JString,
    quic_port: jint,
    discovery_port: jint,
    web_port: jint,
) -> jstring {
    let name = get_str(&mut env, device_name);
    let data = get_str(&mut env, data_dir);
    let recv = get_str(&mut env, receive_dir);
    let share = get_str(&mut env, share_dir);
    let share_opt = if share.is_empty() { None } else { Some(share.as_str()) };

    let json = MeshBridge::start_node(
        &name,
        &data,
        &recv,
        share_opt,
        quic_port as u16,
        discovery_port as u16,
        web_port as u16,
        true,
    );
    to_jstring(&env, json)
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeStopNode(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    to_jstring(&env, MeshBridge::stop_node())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeGetInfo(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    to_jstring(&env, MeshBridge::get_info_json())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeRotateCode(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    to_jstring(&env, MeshBridge::rotate_pairing_code())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeGetPeers(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    to_jstring(&env, MeshBridge::get_peers_json())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeGetEvents(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    to_jstring(&env, MeshBridge::get_events_json())
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativePairWith(
    mut env: JNIEnv,
    _class: JClass,
    addr: JString,
    code: JString,
) -> jstring {
    let a = get_str(&mut env, addr);
    let c = get_str(&mut env, code);
    to_jstring(&env, MeshBridge::pair_with(&a, &c))
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeSendPath(
    mut env: JNIEnv,
    _class: JClass,
    addr: JString,
    path: JString,
) -> jstring {
    let a = get_str(&mut env, addr);
    let p = get_str(&mut env, path);
    to_jstring(&env, MeshBridge::send_path(&a, &p))
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeBroadcastPath(
    mut env: JNIEnv,
    _class: JClass,
    addrs_csv: JString,
    path: JString,
) -> jstring {
    let a = get_str(&mut env, addrs_csv);
    let p = get_str(&mut env, path);
    to_jstring(&env, MeshBridge::broadcast_path(&a, &p))
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativeListRemoteShared(
    mut env: JNIEnv,
    _class: JClass,
    addr: JString,
) -> jstring {
    let a = get_str(&mut env, addr);
    to_jstring(&env, MeshBridge::list_remote_shared(&a))
}

#[no_mangle]
pub extern "system" fn Java_org_localmesh_android_bridge_LocalMeshBridge_nativePullRemoteFile(
    mut env: JNIEnv,
    _class: JClass,
    addr: JString,
    relative_path: JString,
    dest_dir: JString,
) -> jstring {
    let a = get_str(&mut env, addr);
    let rel = get_str(&mut env, relative_path);
    let dst = get_str(&mut env, dest_dir);
    to_jstring(&env, MeshBridge::pull_remote_file(&a, &rel, &dst))
}
