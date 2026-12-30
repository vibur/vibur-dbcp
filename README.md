<img style="float:left" src="http://www.vibur.org/img/vibur-130x130.png" alt="Vibur logo"> 

Vibur DBCP is a concurrent, fast, and full-featured JDBC connection pool, which provides advanced performance
monitoring capabilities, including slow SQL query and large ResultSet detection and logging, query statistics,
a non-starvation guarantee for application threads, and statement caching, among other features. It works as a
standard JDBC `DataSource` with Spring Boot, Hibernate, and other frameworks (with built-in `hibernate-vibur`
integration in Hibernate 5.3–6.x, and direct `DataSource` configuration in Hibernate 7+). Vibur DBCP has been
in active use since 2013.

The project [home page](http://www.vibur.org/) contains a detailed description of all Vibur features and
configuration options, various configuration examples with Spring Boot, Hibernate and Spring Framework, and more.

Vibur DBCP is built on top of [Vibur Object Pool](https://github.com/vibur/vibur-object-pool) - a general-purpose 
concurrent Java object pool.

The project Maven coordinates are:

```xml
<dependency>
  <groupId>org.vibur</groupId>
  <artifactId>vibur-dbcp</artifactId>
  <version>28.0</version>
</dependency>
```

### Zero-Reflection Bytecode Proxies on Java 24+ (since 28.0)

Starting with version **28.0**, Vibur DBCP is packaged as a Multi-Release JAR: it preserves **Java 10+** baseline
compatibility while automatically switching on **Java 24+** to typed JDBC proxy classes generated at runtime via the
standard `java.lang.classfile` API (with zero external bytecode dependencies). This eliminates reflective dispatch,
primitive boxing, and per-call `Object[]` argument allocations, dropping per-row proxy heap allocations to **0 bytes**:

| `ResultSet` Size (× 5 cols) | Java 10–23 Reflective Proxy (Default Config) | Java 24+ Bytecode Proxy (Default Config) | Java 24+ (`includeQueryParameters=false`) | Garbage Saved on Java 24+ |
|---|---:|---:|---:|---:|
| **1 row** | `688 B` | **`384 B`** | **`256 B`** | `-44%` |
| **10 rows** | `1,552 B` | **`384 B`** | **`256 B`** | `-75%` |
| **100 rows** | `10,192 B` (~10 KB) | **`384 B`** | **`256 B`** | **`-96.2%`** |
| **500 rows** | `48,592 B` (~48.6 KB) | **`384 B`** | **`256 B`** | **`-99.2%`** |

*Measured on 64-bit HotSpot (compressed OOPs) across a warmed pool executing a cached `PreparedStatement` with 2 bound
parameters and reading 5 columns per row.*

If you like these Vibur utilities, please ⭐ them here on GitHub. If you're using them in your projects and if you'd like 
to support their future development and upkeep, you can buy-me-a-coffee at:

<a href="https://www.buymeacoffee.com/simeonmalchev"><img src="https://cdn.buymeacoffee.com/buttons/v2/default-orange.png" alt="Buy Me A Coffee" height="41" width="146"></a>
