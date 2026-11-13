### Native MySQL client written in Dart for Dart

[![pub package](https://img.shields.io/pub/v/mysql_client_plus.svg)](https://pub.dev/packages/mysql_client_plus)

See [example](example/) directory for examples and usage

Tested with:
 * MySQL Percona Server 5.7 and 8 versions
 * MariaDB 10, 11 version

### Roadmap

* [x] Auth with mysql_native_password
* [x] Basic connection
* [x] Connection pool
* [x] Query placeholders
* [x] Transactions
* [x] Prepared statements (real, not emulated)
* [x] SSL connection
* [x] Auth using caching_sha2_password (default since MySQL 8)
* [x] Iterating large result sets
* [x] Typed data access
* [x] Send data in binary form when using prepared stmts (do not convert all into strings)
* [x] Multiple resul sets
* [x] Support Empty password
* [x] SSL certificates support && blob support [@insinfo](https://github.com/insinfo/mysql.dart)
* [x] Support Stored procedure callback
* [x] Auth using sha256_password

### Usage

#### Create connection pool

```dart
final pool = MySQLConnectionPool(
  host: '127.0.0.1',
  port: 3306,
  userName: 'your_user',
  password: 'your_password',
  maxConnections: 10,
  databaseName: 'your_database_name', // optional,
  secure: true, 
  //collation: 'utf8_general_ci',
  //timeoutMs: 10000,
  //securityContext: context,
  //onBadCertificate: (certificate) => true,
);
```

#### Or single connection

```dart
final conn = await MySQLConnection.createConnection(
  host: "127.0.0.1",
  port: 3306,
  userName: "your_user",
  password: "your_password",
  databaseName: "your_database_name", // optional
  //collation: 'utf8_general_ci',
  //timeoutMs: 10000,
  //securityContext: context,
  //onBadCertificate: (certificate) => true,
);

// actually connect to database
await conn.connect();
```

**Warning**
By default connection is secure. If you don't want to use SSL (TLS) connection, pass *secure: false*

For `caching_sha2_password` and `sha256_password`, a non-TLS connection that
requires full authentication can opt in to `allowPublicKeyRetrieval: true` on
the connection or pool. This
retrieves the server's RSA key without verifying its identity, and does not
encrypt queries or results; use it only on a trusted local connection. TLS
remains the default.

For compatibility, the current default accepts untrusted TLS certificates.
Set `onBadCertificate: (_) => false` to reject them, and provide a trusted CA
through `securityContext` when using a private certificate authority.

Pooled prepared statements hold their connection until `deallocate()` is called.
Pooled iterable results hold it until the rows stream completes; cancelling the
stream closes that connection so it cannot be reused while a result is pending.

`test/pool_auth_test.dart` uses a disposable MySQL database via `TEST_MYSQL_PORT`.
Set `TEST_MYSQL_COLD_AUTH=1` after resetting the test account's authentication
cache to exercise the full-auth refusal path. To test `sha256_password`, create
the disposable `artist_sha256_test` account and set `TEST_MYSQL_SHA256_USER=1`.
The empty-password test similarly uses `artist_empty_test` and
`TEST_MYSQL_EMPTY_USER=1`.

#### Query database

```dart
var result = await pool.execute("SELECT * FROM book WHERE id = :id", {"id": 1});
```

#### Print result

```dart
  for (final row in result.rows) {
    print(row.assoc());
  }
```

There are two groups of methods to access column data. 
First group returns result as strings.
Second one (methods starting with **typed** prefix) performs conversion to specified type.

F.e.:  

```dart
row.colAt(0); // returns first column as String
row.typedColAt<int>(0); // returns first column as int 
```

Look at [example/main_simple_conn.dart](example/main_simple_conn.dart) for other ways of getting column data, including typed data access.

### Prepared statements

This library supports real prepared statements (using binary protocol).

#### Prepare statement

```dart
var stmt = await conn.prepare(
  "INSERT INTO book (author_id, title, price, created_at) VALUES (?, ?, ?, ?)",
);
```

#### Execute with params

```dart
await stmt.execute([null, 'Some book 1', 120, '2022-01-01']);
await stmt.execute([null, 'Some book 2', 10, '2022-01-01']);
```

#### Deallocate prepared statement

```dart
await stmt.deallocate();
```

### Transactions

To execute queries in transaction, you can use *transactional()* method on *connection* or *pool* object
Example:

```dart
await pool.transactional((conn) async {
  await conn.execute("UPDATE book SET price = :price", {"price": 300});
  await conn.execute("UPDATE book_author SET name = :name", {"name": "John Doe"});
});
```

In case of exception, transaction will roll back automatically.

### Iterating large result sets

In case you need to process large result sets, you can use iterable result set.
To use iterable result set, pass iterable = true, to execute() or prepare() methods.
In this case rows will be ready as soon as they are delivered from the network.
This allows you to process large amount of rows, one by one, in Stream fashion.

When using iterable result set, you need to use **result.rowsStream.listen** instead of **result.rows** to get access to rows.

Example:

```dart
// make query (notice third parameter, iterable=true)
var result = await conn.execute("SELECT * FROM book", {}, true);

result.rowsStream.listen((row) {
  print(row.assoc());
});
```

### Multiple statements queries

This library supports multiple statements in query() method. 
If your query contains multiple statements, result will contain **next** property, which will point to the next result set.

IResulSet class implements Iterable<IResulSet> interface, so you can iterate throw all result sets using for..in loop.

**Multple statements are not supported for prepared statements and iterable result sets.**

For example:

```dart
final resultSets = await conn.execute(
  "SELECT 1 as val_1_1; SELECT 2 as val_2_1, 3 as val_2_2",
);

assert(resultSets.next != null);

for (final result in resultSets) {
  // for every result set
  for (final row in result.rows) {
    // for every row in result set
    print(row.assoc());
  }
}
```

### Tests

Run the unit tests (database-dependent tests are skipped unless configured):

```bash
dart test
```

The legacy integration tests connect to `localhost:3306` as `root` with password
`root`, use the `test_db` database, and create and drop tables and procedures.
Run them only against a disposable local MySQL instance:

```bash
RUN_LOCAL_MYSQL_TESTS=1 dart test --concurrency=1
```

### Error handling

This library throws tree types of exceptions: MySQLServerException, MySQLClientException and MySQLProtocolException.
See api reference for description of each type.

When exception is thrown, connection can be left in **connected** or **closed** state.

As a general rule, if cause of exception is MySQL server error packet, connection will be left in connected state and can be reused. If cause of exception is logical error, such as unexpected packet or something inside parsing of mysql protocol, connection will be closed and can not be used anymore.

It's up to developer to check connection state after catching exception.
Inside your catch block, you can check connection status using **conn.connected** getter and decide what to do next.
