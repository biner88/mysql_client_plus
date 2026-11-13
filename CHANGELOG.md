## 0.2.0

* **Breaking:** Require Dart 3.4 or later, matching the minimum required by the existing runtime dependencies.
* **Breaking:** Non-TLS full authentication with `caching_sha2_password` or `sha256_password` now requires an explicit `allowPublicKeyRetrieval: true`. This retrieves an unverified RSA key and should only be used on a trusted network.
* **Breaking:** Pooled prepared statements retain their connection until `deallocate()`; pooled iterable results retain theirs until consumed or cancelled. Always release these resources to avoid exhausting the pool.
* Change `MySQLConnectionPool.withConnection` to return `Future<T>` and reliably release connections when callbacks fail.
* Fix pool connection limits, waiter handling, shutdown, disconnected connection recovery, and transaction cleanup.
* Fix empty-password authentication, handshake timeouts, interrupted connections, and binary/text result decoding.
* Add integration coverage for pool, transaction, authentication, TLS and result handling. Legacy database tests require explicit opt-in because they modify database tables.

## 0.1.3
* Add support for the caching_sha2_password authentication plugin.
* Fix MaxConnections has no effect  [#1](https://github.com/biner88/mysql_client_plus/issues/2)
* Fix ORDER BY on queries with large TEXT columns causes protocol parsing error  [#1](https://github.com/biner88/mysql_client_plus/issues/3)
## 0.1.2

* Fix Support Urdu Arabic select  [#1](https://github.com/biner88/mysql_client_plus/issues/1)
* Add support queries on JSON data types

## 0.1.1

* feat: Add support for binary queries on TEXT data types

## 0.1.0

* feat: Add support for binary queries on JSON data types

## 0.0.32

* Add support Stored procedure callback [[Test]](test/stored_procedure_test.dart)
* Add support json type, blob type, SSL certificates [[Test]](test/mysql_features_test.dart) [@insinfo](https://github.com/insinfo/mysql.dart)
* Add Auth using sha256_password

## 0.0.31

* Add github repository address

## 0.0.30

* Rename mysql_client to mysql_client_plus

## 0.0.29

* Add support empty password

## 0.0.28

* Add support for unix socket on pool connection

## 0.0.27

* Add timeoutMs param to pool constructor

## 0.0.26

* Change default charset to ut8mb4 (fix emojies)
* Add **timeoutMs** option to connect() method
* Increase default timeout from 5 seconds to 10 seconds

## 0.0.25

* Add support for unix socket connection. See example/main_unix_socket.dart

## 0.0.24

* Fix colByName and typedColByName: ignore column name case

## 0.0.23

* Fix caching_sha2_password auth plugin

## 0.0.22

* Check server supports SSL
* Add support for multiple statements

## 0.0.21

* Fix _lastError reset in _forceClose() and used after

## 0.0.20

* Refactor error handling
* Add section about error handling to README.md
* Fix connection pool bugs
* Fix mysql protocol string parsing (ascii instead of utf8)

## 0.0.19

* Expose mysql server error code in MySQLServerException

## 0.0.18

* Remove general Exception class. Add custom exception classes

## 0.0.17

* Fix string encoding in prepared statements

## 0.0.16

* Fix in transaction flag

## 0.0.15

* Fix capability flags parsing

## 0.0.14

* Fix prepared statement select with params (handle two EOF packets if numOfCols and numOfParams are both > 0)

## 0.0.13

* Fix decoding long strings

## 0.0.12

* Add info about typed access to readme and examples

## 0.0.11

* Implement typed access to column data
* Add tests

## 0.0.10

* Add more docs and examples

## 0.0.9

* Use utf8 charset by default
* Encode all data using utf8.encode() and utf8.decode()

## 0.0.8

* Improve error handling
* Add handling of incomplete packets in _spliPackets() method
* Fix parameters substitution
* Add mysql_client tests

## 0.0.7

* Add doc comments and example

## 0.0.6

* Implement iterable result sets

## 0.0.5

* Implement caching_sha2_password auth plugin
* Refactor data packets handling
* Split data packets
* Fix some bugs

## 0.0.4

* Implement SSL connection
* Fix bug with hardcoded host and port

## 0.0.3

* Implement prepared statements
* Add more tests

## 0.0.2

* Fix readme and docs

## 0.0.1

* Initial version.
