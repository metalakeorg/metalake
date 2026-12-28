#![cfg(feature = "hdfs")]

use metalake::Storage;

#[test]
fn c15b_viewfs_without_fallback() {
    let conf = std::env::temp_dir().join(format!("c15b-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&conf).unwrap();
    std::fs::write(
        conf.join("core-site.xml"),
        "<configuration>\n\
           <property><name>fs.viewfs.mounttable.cluster.link./lake</name>\
           <value>hdfs://localhost:9000/warehouse</value></property>\n\
         </configuration>\n",
    )
    .unwrap();
    unsafe { std::env::set_var("HADOOP_CONF_DIR", &conf) };

    let refused = Storage::new("viewfs://cluster/lake", Vec::<(String, String)>::new()).unwrap_err();
    let report = &refused;
    assert_eq!(report.condition().name(), "MISSING_VIEWFS_FALLBACK");
    assert_eq!(
        report.param("path").as_deref(),
        Some("fs.viewfs.mounttable.cluster.linkFallback")
    );
    assert_eq!(report.param("value").as_deref(), Some("cluster"));
    std::fs::remove_dir_all(&conf).unwrap();
}
