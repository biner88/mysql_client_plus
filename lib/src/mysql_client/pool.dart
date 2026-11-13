import 'dart:async';
import 'dart:io';

import 'package:mysql_client_plus/exception.dart';
import 'package:mysql_client_plus/mysql_client_plus.dart';

/// Class to create and manage pool of database connections
class MySQLConnectionPool {
  final dynamic host;
  final int port;
  final String userName;
  final String _password;
  final int maxConnections;
  final String? databaseName;
  final bool secure;
  final bool allowPublicKeyRetrieval;
  final SecurityContext? securityContext;
  final bool Function(X509Certificate certificate)? onBadCertificate;
  final String collation;
  final int timeoutMs;

  final List<MySQLConnection> _activeConnections = [];
  final List<MySQLConnection> _idleConnections = [];
  final List<Completer<void>> _waiters = [];
  int _pendingConnections = 0;
  bool _closed = false;

  /// Creates new pool
  ///
  /// Almost all parameters are identical to [MySQLConnection.createConnection]
  /// Pass [maxConnections] to tell pool maximum number of connections it can use
  /// [allowPublicKeyRetrieval] permits requesting an unverified RSA key for
  /// non-TLS password authentication; enable it only on a trusted network.
  /// You can specify [timeoutMs], it will be passed to [MySQLConnection.connect] method when creating new connections
  MySQLConnectionPool({
    required this.host,
    required this.port,
    required this.userName,
    required password,
    required this.maxConnections,
    this.databaseName,
    this.secure = true,
    this.allowPublicKeyRetrieval = false,
    this.collation = 'utf8_general_ci',
    this.timeoutMs = 10000,
    this.securityContext,
    this.onBadCertificate,
  }) : _password = password {
    if (maxConnections < 1) {
      throw ArgumentError.value(maxConnections, 'maxConnections');
    }
  }

  /// Number of active connections in this pool
  /// Active are connections which are currently interacting with the database
  int get activeConnectionsQty => _activeConnections.length;

  /// Number of idle connections in this pool
  /// Idle are connections which are currently not interacting with the database and ready to be used
  int get idleConnectionsQty => _idleConnections.length;

  /// Active + Idle connections
  int get allConnectionsQty => activeConnectionsQty + idleConnectionsQty;

  List<MySQLConnection> get _allConnections =>
      _idleConnections + _activeConnections;

  /// See [MySQLConnection.execute]
  Future<IResultSet> execute(
    String query, [
    Map<String, dynamic>? params,
    bool iterable = false,
  ]) async {
    if (iterable) {
      final conn = await _getFreeConnection();
      try {
        final result = await conn.execute(query, params, true);
        if (result is IterableResultSet) {
          result.onConsumed((completed) {
            if (completed) {
              _releaseConnection(conn);
            } else {
              conn.abort();
            }
          });
        } else {
          _releaseConnection(conn);
        }
        return result;
      } catch (_) {
        _releaseConnection(conn);
        rethrow;
      }
    }
    return withConnection((conn) => conn.execute(query, params, iterable));
  }

  /// Closes all connections in this pool and frees resources
  Future<void> close() async {
    _closed = true;
    while (_waiters.isNotEmpty) {
      _waiters.removeAt(0).complete();
    }

    for (final conn in _allConnections) {
      try {
        await conn.close();
      } catch (_) {
        conn.abort();
      }
    }
    _idleConnections.clear();
    _activeConnections.clear();
  }

  /// See [MySQLConnection.prepare]
  Future<PreparedStmt> prepare(String query, [bool iterable = false]) async {
    final conn = await _getFreeConnection();
    try {
      final stmt = await conn.prepare(query, iterable);
      stmt.onDeallocate(() => _releaseConnection(conn));
      return stmt;
    } catch (e) {
      _releaseConnection(conn);
      rethrow;
    }
  }

  /// Get free connection from this pool (possibly new connection) and invoke callback function with this connection
  ///
  /// After callback completes, connection is returned into pool as idle connection
  /// This function returns callback result
  Future<T> withConnection<T>(
    FutureOr<T> Function(MySQLConnection conn) callback,
  ) async {
    final conn = await _getFreeConnection();
    try {
      return await callback(conn);
    } finally {
      _releaseConnection(conn);
    }
  }

  /// See [MySQLConnection.transactional]
  Future<T> transactional<T>(
    FutureOr<T> Function(MySQLConnection conn) callback,
  ) async {
    return withConnection((conn) {
      return conn.transactional(callback);
    });
  }

  Future<MySQLConnection> _getFreeConnection() async {
    while (true) {
      if (_closed) throw MySQLClientException("Connection pool is closed");
      // if there is idle connection, return it
      if (_idleConnections.isNotEmpty) {
        final conn = _idleConnections.removeAt(0);
        if (!conn.connected) continue;
        _activeConnections.add(conn);
        return conn;
      }

      // Include in-flight connections in the pool limit.
      final canCreate = _idleConnections.length +
              _activeConnections.length +
              _pendingConnections <
          maxConnections;

      if (canCreate) {
        _pendingConnections++;
        MySQLConnection? conn;
        try {
          conn = await MySQLConnection.createConnection(
            host: host,
            port: port,
            userName: userName,
            password: _password,
            databaseName: databaseName,
            secure: secure,
            allowPublicKeyRetrieval: allowPublicKeyRetrieval,
            collation: collation,
            securityContext: securityContext,
            onBadCertificate: onBadCertificate,
          );

          await conn.connect(timeoutMs: timeoutMs);
          if (_closed) {
            await conn.close();
            throw MySQLClientException("Connection pool is closed");
          }
          _activeConnections.add(conn);

          // remove connection from pool, if connection is closed
          conn.onClose(() {
            _idleConnections.remove(conn);
            _activeConnections.remove(conn);
            _wakeWaiter();
          });

          return conn;
        } catch (_) {
          conn?.abort();
          rethrow;
        } finally {
          _pendingConnections--;
          _wakeWaiter();
        }
      }

      // all connections are busy, wait for a released connection
      final completer = Completer<void>();
      _waiters.add(completer);
      await completer.future;
    }
  }

  void _releaseConnection(MySQLConnection conn) {
    if (!_activeConnections.remove(conn)) return;
    if (!_closed && conn.connected) _idleConnections.add(conn);
    _wakeWaiter();
  }

  void _wakeWaiter() {
    if (_waiters.isNotEmpty) _waiters.removeAt(0).complete();
  }
}
