//! KCL embedding PoC (fleetr#3). Build without default features for the size baseline.

#[cfg(feature = "kcl")]
fn eval(name: &str, code: &str) {
    use kcl_lang::{ExecProgramArgs, API};
    let args = ExecProgramArgs {
        k_filename_list: vec![name.to_string()],
        k_code_list: vec![code.to_string()],
        ..Default::default()
    };
    match API::default().exec_program(&args) {
        Ok(r) if r.err_message.is_empty() => println!("== {name}: ok\n{}", r.yaml_result),
        Ok(r) => println!("== {name}: err_message\n{}", r.err_message),
        Err(e) => println!("== {name}: Err\n{e:#}"),
    }
}

#[cfg(not(feature = "kcl"))]
fn eval(name: &str, code: &str) {
    println!("== {name}: (baseline, no KCL) {} bytes", code.len());
}

const SCHEMA: &str = r#"schema Container:
    name: str
    image: str

schema Deployment:
    name: str
    replicas: int = 1
    containers: [Container]
    check:
        replicas >= 0, "replicas must be >= 0"
"#;

fn main() {
    let ok = format!(
        "{SCHEMA}\nweb = Deployment {{\n    name = \"web\"\n    replicas = 2\n    containers = [Container {{name = \"app\", image = \"oci:/var/lib/fleetr/app\"}}]\n}}\n"
    );
    let bad_type = format!(
        "{SCHEMA}\nweb = Deployment {{\n    name = \"web\"\n    replicas = \"3\"\n    containers = []\n}}\n"
    );
    let bad_check = format!(
        "{SCHEMA}\nweb = Deployment {{\n    name = \"web\"\n    replicas = -1\n    containers = []\n}}\n"
    );
    eval("ok.k", &ok);
    eval("bad_type.k", &bad_type);
    eval("bad_check.k", &bad_check);
}
