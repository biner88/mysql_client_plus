import 'dart:async';
import 'dart:io';

import 'package:mysql_client_plus/mysql_client_plus.dart';
import 'package:test/test.dart';

void main() {
  final port = int.tryParse(Platform.environment['TEST_MYSQL_PORT'] ?? '');
  MySQLConnectionPool pool(
          {bool secure = true,
          bool allowKey = false,
          int size = 2,
          String password = 'artist_test_password'}) =>
      MySQLConnectionPool(
        host: '127.0.0.1',
        port: port!,
        userName: 'artist_test',
        password: password,
        databaseName: 'artist_server_test',
        secure: secure,
        allowPublicKeyRetrieval: allowKey,
        onBadCertificate: (_) => true,
        maxConnections: size,
        timeoutMs: 3000,
      );
  final skip = port == null
      ? 'Set TEST_MYSQL_PORT for a disposable initialized database'
      : false;

  test('handshake timeout closes the socket', () async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(() => server.close());
    final closed = Completer<void>();
    server.listen((socket) {
      socket.listen((_) {}, onDone: () {
        closed.complete();
        socket.destroy();
      });
    });
    final conn = await MySQLConnection.createConnection(
      host: '127.0.0.1',
      port: server.port,
      userName: 'test',
      password: 'test',
      secure: false,
    );
    await expectLater(
        conn.connect(timeoutMs: 150), throwsA(isA<TimeoutException>()));
    await closed.future.timeout(const Duration(seconds: 2));
    expect(conn.connected, isFalse);
  });

  test('non-TLS full authentication requires explicit public-key retrieval',
      () async {
    final denied = pool(secure: false, size: 1);
    addTearDown(() => denied.close());
    await expectLater(
        denied.execute('SELECT 1').timeout(const Duration(seconds: 5)),
        throwsA(isA<Exception>()));
  },
      skip: skip != false
          ? skip
          : Platform.environment['TEST_MYSQL_COLD_AUTH'] == '1'
              ? false
              : 'Reset the test account authentication cache and set TEST_MYSQL_COLD_AUTH=1');

  test('non-TLS authentication succeeds with opt-in, then via fast auth',
      () async {
    final allowed = pool(secure: false, allowKey: true, size: 1);
    addTearDown(() => allowed.close());
    expect((await allowed.execute('SELECT 1')).rows.single.colAt(0), '1');
    final fast = pool(secure: false, size: 1);
    addTearDown(() => fast.close());
    expect((await fast.execute('SELECT 1')).rows.single.colAt(0), '1');
  }, skip: skip);

  test('sha256_password supports TLS and opt-in non-TLS authentication',
      () async {
    MySQLConnectionPool shaPool(bool secure, bool allowKey) =>
        MySQLConnectionPool(
          host: '127.0.0.1',
          port: port!,
          userName: 'artist_sha256_test',
          password: 'artist_test_password',
          databaseName: 'artist_server_test',
          secure: secure,
          allowPublicKeyRetrieval: allowKey,
          onBadCertificate: (_) => true,
          maxConnections: 1,
          timeoutMs: 3000,
        );
    final denied = shaPool(false, false),
        allowed = shaPool(false, true),
        tls = shaPool(true, false);
    addTearDown(() async {
      await denied.close();
      await allowed.close();
      await tls.close();
    });
    await expectLater(
        denied.execute('SELECT 1').timeout(const Duration(seconds: 5)),
        throwsA(isA<Exception>()));
    expect((await allowed.execute('SELECT 1')).rows.single.colAt(0), '1');
    expect((await tls.execute('SELECT 1')).rows.single.colAt(0), '1');
  },
      skip: skip != false
          ? skip
          : Platform.environment['TEST_MYSQL_SHA256_USER'] == '1'
              ? false
              : 'Create the disposable sha256_password test account and set TEST_MYSQL_SHA256_USER=1');

  test('non-TLS authentication permits an empty password without key retrieval',
      () async {
    final db = MySQLConnectionPool(
      host: '127.0.0.1',
      port: port!,
      userName: 'artist_empty_test',
      password: '',
      databaseName: 'artist_server_test',
      secure: false,
      maxConnections: 1,
    );
    addTearDown(() => db.close());
    expect((await db.execute('SELECT 1')).rows.single.colAt(0), '1');
  },
      skip: skip != false
          ? skip
          : Platform.environment['TEST_MYSQL_EMPTY_USER'] == '1'
              ? false
              : 'Create the disposable empty-password test account and set TEST_MYSQL_EMPTY_USER=1');

  test(
      'pool respects its limit, releases errors, and transaction rollback works',
      () async {
    final db = pool(size: 2);
    addTearDown(() => db.close());
    await db.execute('DROP TABLE IF EXISTS pool_test');
    await db.execute(
        'CREATE TABLE pool_test (id INT PRIMARY KEY, value INT NOT NULL)');
    await db.execute('INSERT INTO pool_test VALUES (1,10)');
    await expectLater(db.transactional((conn) async {
      await conn.execute('UPDATE pool_test SET value=99 WHERE id=1');
      throw StateError('rollback');
    }), throwsA(isA<StateError>()));
    expect(
        (await db.execute('SELECT value FROM pool_test WHERE id=1'))
            .rows
            .single
            .colAt(0),
        '10');
    await db.transactional(
        (conn) => conn.execute('UPDATE pool_test SET value=20 WHERE id=1'));
    expect(
        (await db.execute('SELECT value FROM pool_test WHERE id=1'))
            .rows
            .single
            .colAt(0),
        '20');
    await expectLater(db.withConnection((_) => throw StateError('callback')),
        throwsA(isA<StateError>()));
    final ids = await Future.wait(List.generate(
        12,
        (_) => db.withConnection((conn) async {
              expect(db.allConnectionsQty, lessThanOrEqualTo(2));
              return (await conn.execute('SELECT CONNECTION_ID(), SLEEP(0.03)'))
                  .rows
                  .single
                  .colAt(0);
            })));
    expect(ids.toSet().length, lessThanOrEqualTo(2));
    expect(db.allConnectionsQty, lessThanOrEqualTo(2));
    expect((await db.execute('SELECT 1')).rows.single.colAt(0), '1');
  }, skip: skip);

  test(
      'pooled prepared statements and streams retain connections until finished',
      () async {
    final db = pool(size: 1);
    addTearDown(() => db.close());
    final stmt = await db.prepare('SELECT ? AS value');
    var completed = false;
    final waiting = db.execute('SELECT 2').then((value) {
      completed = true;
      return value;
    });
    await Future.delayed(const Duration(milliseconds: 100));
    expect(completed, isFalse);
    expect((await stmt.execute([7])).rows.single.colAt(0), '7');
    await stmt.deallocate();
    await stmt.deallocate();
    await expectLater(stmt.execute([7]), throwsA(isA<Exception>()));
    expect(
        (await waiting.timeout(const Duration(seconds: 3)))
            .rows
            .single
            .colAt(0),
        '2');
    final streamResult =
        await db.execute('SELECT 1 UNION ALL SELECT 2', null, true);
    completed = false;
    final next = db.execute('SELECT 3').then((value) {
      completed = true;
      return value;
    });
    await Future.delayed(const Duration(milliseconds: 100));
    expect(completed, isFalse);
    expect((await streamResult.rowsStream.toList()).map((row) => row.colAt(0)),
        ['1', '2']);
    expect(
        (await next.timeout(const Duration(seconds: 3))).rows.single.colAt(0),
        '3');
    final cancelled =
        await db.execute('SELECT 1 UNION ALL SELECT 2', null, true);
    expect((await cancelled.rowsStream.take(1).toList()).single.colAt(0), '1');
    expect(
        (await db.execute('SELECT 4').timeout(const Duration(seconds: 3)))
            .rows
            .single
            .colAt(0),
        '4');
  }, skip: skip);

  test('cold pool limits 100 simultaneous requests', () async {
    final db = pool(size: 2);
    addTearDown(() => db.close());
    final ids = await Future.wait(List.generate(
        100,
        (_) => db.withConnection((conn) async =>
            (await conn.execute('SELECT CONNECTION_ID(), SLEEP(0.01)'))
                .rows
                .single
                .colAt(0)))).timeout(const Duration(seconds: 15));
    expect(ids.toSet().length, lessThanOrEqualTo(2));
    expect(db.allConnectionsQty, lessThanOrEqualTo(2));
  }, skip: skip);

  test('connection failures wake pool waiters', () async {
    final db =
        pool(secure: false, allowKey: true, size: 1, password: 'incorrect');
    addTearDown(() => db.close());
    final attempts = List.generate(3, (_) async {
      try {
        await db.execute('SELECT 1');
        return false;
      } catch (_) {
        return true;
      }
    });
    expect(await Future.wait(attempts).timeout(const Duration(seconds: 10)),
        everyElement(isTrue));
  }, skip: skip);

  test('TLS rejects an untrusted certificate unless explicitly accepted',
      () async {
    final strict = MySQLConnectionPool(
      host: '127.0.0.1',
      port: port!,
      userName: 'artist_test',
      password: 'artist_test_password',
      databaseName: 'artist_server_test',
      secure: true,
      onBadCertificate: (_) => false,
      maxConnections: 1,
      timeoutMs: 3000,
    );
    addTearDown(() => strict.close());
    await expectLater(
        strict.execute('SELECT 1').timeout(const Duration(seconds: 5)),
        throwsA(isA<Exception>()));
    final trustedForTest = pool(size: 1);
    addTearDown(() => trustedForTest.close());
    expect(
        (await trustedForTest.execute('SELECT 1')).rows.single.colAt(0), '1');
  }, skip: skip);

  test('closing the pool wakes queued callers', () async {
    final db = pool(size: 1);
    final started = Completer<void>(), finish = Completer<void>();
    final holding = db.withConnection<void>((_) async {
      started.complete();
      await finish.future;
    });
    await started.future;
    final waiting = db.execute('SELECT 1');
    final failure = expectLater(waiting, throwsA(isA<Exception>()));
    await db.close();
    await failure.timeout(const Duration(seconds: 3));
    finish.complete();
    await holding;
    await expectLater(db.execute('SELECT 1'), throwsA(isA<Exception>()));
  }, skip: skip);

  test('closing the pool fails an in-flight query promptly', () async {
    final db = pool(size: 1);
    final result = db.execute('SELECT SLEEP(10)');
    final failure = expectLater(result, throwsA(isA<Exception>()));
    await Future.delayed(const Duration(milliseconds: 300));
    await db.close();
    await failure.timeout(const Duration(seconds: 3));
  }, skip: skip);

  test('a dropped connection fails its query and the pool reconnects',
      () async {
    final db = pool(size: 1), controller = pool(size: 1);
    addTearDown(() async {
      await db.close();
      await controller.close();
    });
    final id =
        (await db.execute('SELECT CONNECTION_ID()')).rows.single.colAt(0);
    final waiting = db.execute('SELECT SLEEP(10)');
    final failure = expectLater(waiting, throwsA(isA<Exception>()));
    await Future.delayed(const Duration(milliseconds: 200));
    final queued = db.execute('SELECT 42');
    await controller.execute('KILL CONNECTION $id');
    await failure.timeout(const Duration(seconds: 3));
    expect(
        (await queued.timeout(const Duration(seconds: 3))).rows.single.colAt(0),
        '42');
    expect(
        (await db.execute('SELECT 1').timeout(const Duration(seconds: 3)))
            .rows
            .single
            .colAt(0),
        '1');
  }, skip: skip);

  test('ordered large geometry text results decode correctly', () async {
    final setup = pool(size: 1);
    final query = pool(size: 1);
    addTearDown(() async {
      await setup.execute('DROP TABLE IF EXISTS issue_3_polygons');
      await setup.close();
      await query.close();
    });
    await setup.execute('DROP TABLE IF EXISTS issue_3_polygons');
    await setup.execute(
        'CREATE TABLE issue_3_polygons (id INT PRIMARY KEY, name VARCHAR(30), geometry GEOMETRY NOT NULL, category INT, source VARCHAR(10), is_active BOOLEAN)');
    for (var start = 0; start < 1500; start += 250) {
      final rows = List.generate(250, (offset) {
        final id = start + offset;
        final count = 200 + (id * 67 % 4300);
        final source = id % 5 == 0 ? 'NULL' : "'s${id % 7}'";
        return "($id, 'name $id', ST_GeomFromText(CONCAT('LINESTRING(', REPEAT('0 0,', $count), '1 1)')), ${id % 11}, $source, 1)";
      });
      await setup
          .execute('INSERT INTO issue_3_polygons VALUES ${rows.join(',')}');
    }
    const select =
        "SELECT id, name, ST_AsText(geometry, 'axis-order=long-lat') AS wkt, category, source FROM issue_3_polygons WHERE is_active = 1";
    final result = await query.execute('$select ORDER BY category, source, id');
    expect(result.rows.length, 1500);
    for (final row in result.rows) {
      final id = int.parse(row.colByName('id')!);
      final count = 200 + (id * 67 % 4300);
      expect(row.colByName('name'), 'name $id');
      expect(row.colByName('wkt'), 'LINESTRING(${'0 0,' * count}1 1)');
      expect(row.colByName('category'), '${id % 11}');
      expect(row.colByName('source'), id % 5 == 0 ? null : 's${id % 7}');
    }
    final limited =
        await query.execute('$select ORDER BY category, source, id LIMIT 5');
    expect(limited.rows.map((row) => row.colByName('id')).toList(),
        result.rows.take(5).map((row) => row.colByName('id')).toList());
    final unordered = await query.execute(select);
    expect(unordered.rows.length, 1500);
  }, skip: skip);

  test('binary collations remain text while binary data remains bytes',
      () async {
    final db = pool(size: 1);
    addTearDown(() => db.close());
    await db.execute('DROP TABLE IF EXISTS collation_test');
    await db.execute(
        'CREATE TABLE collation_test (ascii_text CHAR(4) CHARACTER SET ascii COLLATE ascii_bin, unicode_text VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, bytes VARBINARY(4), blob_data BLOB)');
    await db.execute(
        "INSERT INTO collation_test VALUES ('abc','中文',0x00FF,0x01FF)");
    void check(ResultSetRow row) {
      expect(row.colByName('ascii_text'), 'abc');
      expect(row.colByName('unicode_text'), '中文');
      expect(row.colByName('bytes'), [0, 255]);
      expect(row.colByName('blob_data'), [1, 255]);
    }

    check((await db.execute('SELECT * FROM collation_test')).rows.single);
    final stmt = await db.prepare('SELECT * FROM collation_test');
    check((await stmt.execute([])).rows.single);
    await stmt.deallocate();
  }, skip: skip);
}
