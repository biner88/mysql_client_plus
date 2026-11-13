import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:mysql_client_plus/mysql_protocol.dart';
import 'package:mysql_client_plus/exception.dart';

enum _MySQLConnectionState {
  fresh,
  waitInitialHandshake,
  initialHandshakeResponseSend,
  connectionEstablished,
  waitingCommandResponse,
  quitCommandSend,
  closed,
}

/// Main class to interact with MySQL database
///
/// Use [MySQLConnection.createConnection] to create connection
class MySQLConnection {
  Socket _socket;
  Socket getSocket() {
    return _socket;
  }

  bool _connected = false;
  StreamSubscription<Uint8List>? _socketSubscription;
  _MySQLConnectionState _state = _MySQLConnectionState.fresh;
  final String _username;
  final String _password;
  final String _collation;
  final String? _databaseName;
  Future<void> Function(Uint8List data)? _responseCallback;
  void Function(Object error)? _abortPending;
  final List<void Function()> _onCloseCallbacks = [];
  bool _inTransaction = false;
  final bool _secure;
  final bool _allowPublicKeyRetrieval;
  Uint8List? _authSeed;
  bool _awaitingServerPublicKey = false;
  final List<int> _incompleteBufferData = [];
  Object? _lastError;
  int _serverCapabilities = 0;
  String? _activeAuthPluginName;
  int _timeoutMs = 10000;
  SecurityContext? _securityContext;
  bool Function(X509Certificate certificate)? _onBadCertificate;

  MySQLConnection._({
    required Socket socket,
    required String username,
    required String password,
    required String collation,
    bool secure = true,
    bool allowPublicKeyRetrieval = false,
    String? databaseName,
  })  : _socket = socket,
        _username = username,
        _password = password,
        _databaseName = databaseName,
        _secure = secure,
        _allowPublicKeyRetrieval = allowPublicKeyRetrieval,
        _collation = collation;

  /// Creates connection with provided options.
  ///
  /// Keep in mind, **this is async** function. So you need to await result.
  /// Don't forget to call [MySQLConnection.connect] to actually connect to database, or you will get errors.
  /// See examples directory for code samples.
  ///
  /// [host] host to connect to. Can be String or InternetAddress.
  /// [userName] database user name.
  /// [password] user password.
  /// [secure] If true - TLS will be used, if false - ordinary TCP connection.
  /// [allowPublicKeyRetrieval] permits requesting an unverified RSA key for
  /// non-TLS password authentication; enable it only on a trusted network.
  /// [databaseName] Optional database name to connect to.
  /// [collation] Optional collaction to use.
  ///
  /// By default after connection is established, this library executes query to switch connection charset and collation:
  ///
  /// ```
  /// SET @@collation_connection=$_collation, @@character_set_client=utf8mb4, @@character_set_connection=utf8mb4, @@character_set_results=utf8mb4
  /// ```
  static Future<MySQLConnection> createConnection({
    required dynamic host,
    required int port,
    required String userName,
    required String password,
    bool secure = true,
    bool allowPublicKeyRetrieval = false,
    String? databaseName,
    String collation = 'utf8mb4_general_ci',
    SecurityContext? securityContext,
    bool Function(X509Certificate certificate)? onBadCertificate,
  }) async {
    // Logger.level = loggingLevel;
    // logger.d("Establishing socket connection");
    final Socket socket = await Socket.connect(host, port);
    // logger.d("Socket connection established");
    if (socket.address.type != InternetAddressType.unix) {
      // no support for extensions on sockets
      socket.setOption(SocketOption.tcpNoDelay, true);
    }

    final client = MySQLConnection._(
      socket: socket,
      username: userName,
      password: password,
      databaseName: databaseName,
      secure: secure,
      allowPublicKeyRetrieval: allowPublicKeyRetrieval,
      collation: collation,
    );

    client._securityContext = securityContext;
    client._onBadCertificate = onBadCertificate;

    return client;
  }

  /// Returns true if this connection can be used to interact with database
  bool get connected {
    return _connected;
  }

  /// Registers callack to be executed when this connection is closed
  void onClose(void Function() callback) {
    _onCloseCallbacks.add(callback);
  }

  /// Initiate connection to database. To close connection, invoke [MySQLConnection.close] method.
  ///
  /// Default [timeoutMs] is 10000 milliseconds
  Future<void> connect({int timeoutMs = 10000}) async {
    if (_state != _MySQLConnectionState.fresh) {
      throw MySQLClientException("Can not connect: status is not fresh");
    }

    _timeoutMs = timeoutMs;

    _state = _MySQLConnectionState.waitInitialHandshake;

    _socketSubscription = _socket.listen((data) {
      for (final chunk in _splitPackets(data)) {
        _processSocketData(chunk)
            .onError((error, stackTrace) => _lastError = error);
      }
    }, onError: (Object error, StackTrace _) => _handleSocketClose(error));

    _socketSubscription!.onDone(() {
      _handleSocketClose();
    });

    try {
      await Future.doWhile(() async {
        if (_lastError != null) throw _lastError!;
        if (_state == _MySQLConnectionState.closed) {
          throw MySQLClientException('Connection closed');
        }
        if (_state == _MySQLConnectionState.connectionEstablished) return false;
        await Future.delayed(Duration(milliseconds: 100));
        return true;
      }).timeout(Duration(milliseconds: timeoutMs));

      await execute(
        'SET @@collation_connection=$_collation, @@character_set_client=utf8mb4, @@character_set_connection=utf8mb4, @@character_set_results=utf8mb4',
      );
    } catch (_) {
      _forceClose();
      rethrow;
    }
  }

  void _handleSocketClose([Object? cause]) {
    final error = cause ?? MySQLClientException('Connection closed');
    _lastError = error;
    _abortPending?.call(error);
    _abortPending = null;
    _connected = false;
    _state = _MySQLConnectionState.closed;
    _socket.destroy();

    for (var element in _onCloseCallbacks) {
      element();
    }
    _onCloseCallbacks.clear();
  }

  Future<void> _processSocketData(Uint8List data) async {
    // logger.d("Processing socket data. Current state is $_state");
    // logger.v(data);
    if (_state == _MySQLConnectionState.closed) {
      // don't process any data if state is closed
      return;
    }

    if (_state == _MySQLConnectionState.waitInitialHandshake) {
      await _processInitialHandshake(data);
      return;
    }

    if (_state == _MySQLConnectionState.initialHandshakeResponseSend) {
      // check for auth switch request
      if (data.length > 4 && data[4] == 0xfe) {
        final authSwitchPacket = MySQLPacket.decodeAuthSwitchRequestPacket(
          data,
        );

        final payload =
            authSwitchPacket.payload as MySQLPacketAuthSwitchRequest;
        // logger.d("Processing AuthSwitchRequestPacket");
        _activeAuthPluginName = payload.authPluginName;
        _authSeed = Uint8List.fromList(
          payload.authPluginData.take(20).toList(),
        );

        switch (payload.authPluginName) {
          case 'mysql_native_password':
            final responsePayload =
                MySQLPacketAuthSwitchResponse.createWithNativePassword(
              password: _password,
              challenge: payload.authPluginData.sublist(0, 20),
            );
            final responsePacket = MySQLPacket(
              sequenceID: authSwitchPacket.sequenceID + 1,
              payload: responsePayload,
              payloadLength: 0,
            );

            _socket.add(responsePacket.encode());
            return;
          case 'caching_sha2_password':
            final response = MySQLPacket(
              sequenceID: authSwitchPacket.sequenceID + 1,
              payload:
                  MySQLPacketAuthSwitchResponse.createWithCachingSha2Password(
                password: _password,
                challenge: _authSeed!,
              ),
              payloadLength: 0,
            );
            _socket.add(response.encode());
            return;
          case 'sha256_password':
            if (_secure) {
              final response = MySQLPacket(
                sequenceID: authSwitchPacket.sequenceID + 1,
                payload: MySQLPacketAuthSwitchResponse(
                  authData: Uint8List.fromList(utf8.encode('$_password\u0000')),
                ),
                payloadLength: 0,
              );
              _socket.add(response.encode());
            } else {
              if (!_allowPublicKeyRetrieval && _password.isNotEmpty) {
                throw MySQLClientException(
                    'sha256_password requires TLS or allowPublicKeyRetrieval');
              }
              _awaitingServerPublicKey = _password.isNotEmpty;
              _socket.add(MySQLPacket(
                sequenceID: authSwitchPacket.sequenceID + 1,
                payload: MySQLPacketAuthSwitchResponse(
                    authData: _password.isEmpty
                        ? Uint8List(0)
                        : Uint8List.fromList([1])),
                payloadLength: 0,
              ).encode());
            }
            return;
          default:
            throw MySQLClientException(
              "Unsupported auth plugin name: ${payload.authPluginName}",
            );
        }
      }

      MySQLPacket packet;

      try {
        packet = MySQLPacket.decodeGenericPacket(data);
      } catch (e) {
        // logger.e("Skipping invalid packet: $data");
        rethrow;
      }

      if (packet.payload is MySQLPacketExtraAuthData) {
        assert(_activeAuthPluginName != null);

        final payload = packet.payload as MySQLPacketExtraAuthData;
        if (_awaitingServerPublicKey) {
          final seed = _authSeed;
          if (seed == null || seed.isEmpty) {
            throw MySQLClientException('Missing authentication challenge');
          }
          final encrypted = MySQLPacketAuthMoreData.encryptPasswordWithRSA(
            password: _password,
            publicKeyPem: payload.pluginData.replaceAll('\u0000', ''),
            challenge: seed,
          );
          _awaitingServerPublicKey = false;
          _socket.add(
            MySQLPacket(
              sequenceID: packet.sequenceID + 1,
              payload: MySQLPacketAuthSwitchResponse(authData: encrypted),
              payloadLength: 0,
            ).encode(),
          );
          return;
        }
        if (_activeAuthPluginName != 'caching_sha2_password') {
          throw MySQLClientException(
            "Unexpected auth plugin name $_activeAuthPluginName, while receiving MySQLPacketExtraAuthData packet",
          );
        }
        if (payload.pluginData.isEmpty) {
          throw MySQLClientException('Empty authentication data');
        }
        final status = payload.pluginData.codeUnitAt(0);

        if (status == 3) {
          // server has password cache. just ignore
          return;
        } else if (status == 4) {
          if (!_secure) {
            if (!_allowPublicKeyRetrieval) {
              throw MySQLClientException(
                'caching_sha2_password requires TLS or allowPublicKeyRetrieval',
              );
            }
            _awaitingServerPublicKey = true;
            _socket.add(
              MySQLPacket(
                sequenceID: packet.sequenceID + 1,
                payload: MySQLPacketAuthSwitchResponse(
                  authData: Uint8List.fromList([2]),
                ),
                payloadLength: 0,
              ).encode(),
            );
            return;
          }
          final authExtraDataResponse = MySQLPacket(
            sequenceID: packet.sequenceID + 1,
            payload: MySQLPacketExtraAuthDataResponse(
              data: Uint8List.fromList(utf8.encode(_password)),
            ),
            payloadLength: 0,
          );

          _socket.add(authExtraDataResponse.encode());
          return;
        } else {
          throw MySQLClientException("Unsupported extra auth data: $data");
        }
      }
      // support sha256_password
      if (packet.payload is MySQLPacketAuthMoreData) {
        assert(_activeAuthPluginName != null);

        if (_activeAuthPluginName != 'sha256_password') {
          throw MySQLClientException(
            "Unexpected plugin for AuthMoreData: $_activeAuthPluginName",
          );
        }

        if (_secure == false) {
          throw MySQLClientException(
            "Auth plugin sha256_password is supported only with secure connections. Pass secure: true or use another auth method",
          );
        }

        final payload = packet.payload as MySQLPacketAuthMoreData;
        final subType = payload.pluginData[0];

        if (subType == 0x01) {
          // The server requires a public key request
          _socket.add(Uint8List.fromList([0x01]));
          return;
        } else if (subType == 0x04) {
          // The server sent the RSA public key
          final publicKeyPem = utf8.decode(payload.pluginData.sublist(1));
          final encrypted = MySQLPacketAuthMoreData.encryptPasswordWithRSA(
            password: _password,
            publicKeyPem: publicKeyPem,
          );

          final response = MySQLPacket(
            sequenceID: packet.sequenceID + 1,
            payload: MySQLPacketAuthSwitchResponse(authData: encrypted),
            payloadLength: 0,
          );

          _socket.add(response.encode());
          return;
        } else {
          throw MySQLClientException(
            "Unknown sha256_password AuthMoreData subtype: $subType",
          );
        }
      }
      if (packet.isErrorPacket()) {
        final errorPayload = packet.payload as MySQLPacketError;
        throw MySQLServerException(
          errorPayload.errorMessage,
          errorPayload.errorCode,
        );
      }

      if (packet.isOkPacket()) {
        // logger.i("Got OK packet. Connection established");
        _state = _MySQLConnectionState.connectionEstablished;
        _connected = true;
      }

      return;
    }

    if (_state == _MySQLConnectionState.waitingCommandResponse) {
      _processCommandResponse(data);
      return;
    }

    throw MySQLClientException(
      "Skipping socket data, because of connection bad state\nState: ${_state.name}\nData: $data",
    );
  }

  Iterable<Uint8List> _splitPackets(Uint8List data) sync* {
    if (_incompleteBufferData.isNotEmpty) {
      final tmp = Uint8List.fromList(_incompleteBufferData + data.toList());
      data = tmp;
      _incompleteBufferData.clear();
    }

    Uint8List view = data;

    while (true) {
      // if packet size is less then 4 bytes, we can not even detect payload length and total packet size
      // so just append data to incomplete buffer
      if (view.length < 4) {
        _incompleteBufferData.addAll(view);
        break;
      }

      final packetLength = MySQLPacket.getPacketLength(view);

      if (view.lengthInBytes < packetLength) {
        // incomplete packet
        _incompleteBufferData.addAll(view);
        break;
      }

      final chunk = Uint8List.sublistView(view, 0, packetLength);

      yield chunk;

      view = Uint8List.sublistView(view, packetLength);

      if (view.isEmpty) {
        break;
      }
    }
  }

  Future<void> _processInitialHandshake(Uint8List data) async {
    if (MySQLPacket.detectPacketType(data) == MySQLGenericPacketType.error) {
      final packet = MySQLPacket.decodeGenericPacket(data);
      final payload = packet.payload as MySQLPacketError;
      throw MySQLServerException(payload.errorMessage, payload.errorCode);
    }

    final packet = MySQLPacket.decodeInitialHandshake(data);
    final payload = packet.payload;

    if (payload is! MySQLPacketInitialHandshake) {
      throw MySQLClientException("Expected MySQLPacketInitialHandshake packet");
    }

    _serverCapabilities = payload.capabilityFlags;
    _authSeed = Uint8List.fromList([
      ...payload.authPluginDataPart1,
      ...?payload.authPluginDataPart2?.take(12),
    ]);

    if (_secure && (_serverCapabilities & mysqlCapFlagClientSsl == 0)) {
      throw MySQLClientException(
        "Server does not support SSL connection. Pass secure: false to createConnection or enable SSL support",
      );
    }

    if (_secure) {
      Future<void> initiateSSL() async {
        final responsePayload = MySQLPacketSSLRequest.createDefault(
          initialHandshakePayload: payload,
          connectWithDB: _databaseName != null,
        );

        final responsePacket = MySQLPacket(
          sequenceID: 1,
          payload: responsePayload,
          payloadLength: 0,
        );

        _socket.add(responsePacket.encode());

        _socketSubscription?.pause();

        final secureSocket = await SecureSocket.secure(
          _socket,
          context: _securityContext,
          onBadCertificate: _onBadCertificate ?? ((cert) => true),
        );
        _socket = secureSocket;
        _socketSubscription = _socket.listen((data) {
          for (final chunk in _splitPackets(data)) {
            _processSocketData(chunk)
                .onError((error, stackTrace) => _lastError = error);
          }
        }, onError: (Object error, StackTrace _) => _handleSocketClose(error));

        _socketSubscription!.onDone(() {
          _handleSocketClose();
        });
      }

      await initiateSSL();
    }

    final authPluginName = payload.authPluginName;
    _activeAuthPluginName = authPluginName;

    final sequenceId = _secure ? 2 : 1;

    switch (authPluginName) {
      case 'mysql_native_password':
        final responsePayload =
            MySQLPacketHandshakeResponse41.createWithNativePassword(
          username: _username,
          password: _password,
          initialHandshakePayload: payload,
        );
        responsePayload.database = _databaseName;
        final responsePacket = MySQLPacket(
          payload: responsePayload,
          sequenceID: sequenceId,
          payloadLength: 0,
        );
        _state = _MySQLConnectionState.initialHandshakeResponseSend;
        _socket.add(responsePacket.encode());
        break;

      case 'caching_sha2_password':
        final responsePayload =
            MySQLPacketHandshakeResponse41.createWithCachingSha2Password(
          username: _username,
          password: _password,
          initialHandshakePayload: payload,
        );
        responsePayload.database = _databaseName;
        final responsePacket = MySQLPacket(
          payload: responsePayload,
          sequenceID: sequenceId,
          payloadLength: 0,
        );
        _state = _MySQLConnectionState.initialHandshakeResponseSend;
        _socket.add(responsePacket.encode());
        break;

      case 'sha256_password':
        if (!_secure && !_allowPublicKeyRetrieval && _password.isNotEmpty) {
          throw MySQLClientException(
              'sha256_password requires TLS or allowPublicKeyRetrieval');
        }
        _awaitingServerPublicKey = !_secure && _password.isNotEmpty;
        final responsePayload =
            MySQLPacketHandshakeResponse41.createWithSha256Password(
          username: _username,
          password: _password,
          initialHandshakePayload: payload,
          secure: _secure,
        );
        responsePayload.database = _databaseName;
        final responsePacket = MySQLPacket(
          payload: responsePayload,
          sequenceID: sequenceId,
          payloadLength: 0,
        );
        _state = _MySQLConnectionState.initialHandshakeResponseSend;
        _socket.add(responsePacket.encode());
        break;

      default:
        throw MySQLClientException(
          "Unsupported auth plugin name: $authPluginName",
        );
    }
  }

  void _processCommandResponse(Uint8List data) {
    // logger.d("Processing command response packet");
    assert(_responseCallback != null);
    _responseCallback!(data);
  }

  /// Executes given [query]
  ///
  /// [execute] can be used to make any query type (SELECT, INSERT, UPDATE)
  /// You can pass named parameters using [params]
  /// Pass [iterable] true if you want to receive rows one by one in Stream fashion
  Future<IResultSet> execute(
    String query, [
    Map<String, dynamic>? params,
    bool iterable = false,
    Duration? queryTimeout,
  ]) async {
    if (!_connected) {
      throw MySQLClientException("Can not execute query: connection closed");
    }

    // wait for ready state
    if (_state != _MySQLConnectionState.connectionEstablished) {
      await _waitForState(_MySQLConnectionState.connectionEstablished)
          .timeout(Duration(milliseconds: _timeoutMs));
    }

    _state = _MySQLConnectionState.waitingCommandResponse;

    if (params != null && params.isNotEmpty) {
      try {
        query = _substitureParams(query, params);
      } catch (e) {
        _state = _MySQLConnectionState.connectionEstablished;
        rethrow;
      }
    }

    final payload = MySQLPacketCommQuery(query: query);

    final packet = MySQLPacket(
      sequenceID: 0,
      payload: payload,
      payloadLength: 0,
    );

    final completer = Completer<IResultSet>();

    /**
     * 0 - initial
     * 1 - columnCount decoded
     * 2 - columnDefs parsed
     * 3 - eofParsed
     * 4 - rowsParsed
     */
    int state = 0;
    int colsCount = 0;
    List<MySQLColumnDefinitionPacket> colDefs = [];
    List<MySQLResultSetRowPacket> resultSetRows = [];

    // support for iterable result set
    IterableResultSet? iterableResultSet;
    StreamSink<ResultSetRow>? sink;
    _abortPending = (error) {
      if (!completer.isCompleted) {
        completer.completeError(error);
      } else if (sink != null && state != 4) {
        sink!.addError(error);
        unawaited(sink!.close());
      }
    };

    // used as a pointer to handle multiple result sets
    IResultSet? currentResultSet;
    IResultSet? firstResultSet;

    _responseCallback = (data) async {
      try {
        MySQLPacket? packet;

        switch (state) {
          case 0:
            // if packet is OK packet, there is no data
            if (MySQLPacket.detectPacketType(data) ==
                MySQLGenericPacketType.ok) {
              final okPacket = MySQLPacket.decodeGenericPacket(data);
              _state = _MySQLConnectionState.connectionEstablished;
              completer.complete(
                EmptyResultSet(okPacket: okPacket.payload as MySQLPacketOK),
              );

              return;
            }

            packet = MySQLPacket.decodeColumnCountPacket(data);
            break;
          case 1:
            packet = MySQLPacket.decodeColumnDefPacket(data);
            break;
          case 2:
            packet = MySQLPacket.decodeGenericPacket(data);
            if (packet.isEOFPacket()) {
              state = 3;
            }
            break;
          case 3:
            if (iterable) {
              if (iterableResultSet == null) {
                iterableResultSet = IterableResultSet._(columns: colDefs);

                sink = iterableResultSet!._sink;
                completer.complete(iterableResultSet);
              }

              // check eof
              if (MySQLPacket.detectPacketType(data) ==
                  MySQLGenericPacketType.eof) {
                state = 4;

                _state = _MySQLConnectionState.connectionEstablished;
                await sink!.close();
                return;
              }

              packet = MySQLPacket.decodeResultSetRowPacket(data, colDefs);
              final values = (packet.payload as MySQLResultSetRowPacket).values;
              sink!.add(ResultSetRow._(colDefs: colDefs, values: values));
              packet = null;
              break;
            } else {
              // check eof
              if (MySQLPacket.detectPacketType(data) ==
                  MySQLGenericPacketType.eof) {
                final resultSetPacket = MySQLPacketResultSet(
                  columnCount: BigInt.from(colsCount),
                  columns: colDefs,
                  rows: resultSetRows,
                );

                final resultSet = ResultSet._(resultSetPacket: resultSetPacket);

                if (currentResultSet != null) {
                  currentResultSet!.next = resultSet;
                } else {
                  firstResultSet = resultSet;
                }
                currentResultSet = resultSet;

                final eofPacket = MySQLPacket.decodeGenericPacket(data);
                final eofPayload = eofPacket.payload as MySQLPacketEOF;

                if (eofPayload.statusFlags & mysqlServerFlagMoreResultsExists !=
                    0) {
                  if (isStoreProcedureQuery(query)) {
                    state = 4;
                    _state = _MySQLConnectionState.connectionEstablished;
                    completer.complete(firstResultSet);
                    return;
                  }
                  state = 0;
                  colsCount = 0;
                  colDefs = [];
                  resultSetRows = [];
                  return;
                } else {
                  // there is no more results, just return
                  state = 4;
                  _state = _MySQLConnectionState.connectionEstablished;
                  completer.complete(firstResultSet);
                  return;
                }
              }

              packet = MySQLPacket.decodeResultSetRowPacket(data, colDefs);
              break;
            }
        }

        if (packet != null) {
          final payload = packet.payload;

          if (payload is MySQLPacketError) {
            completer.completeError(
              MySQLServerException(payload.errorMessage, payload.errorCode),
            );
            _state = _MySQLConnectionState.connectionEstablished;
            return;
          } else if (payload is MySQLPacketOK || payload is MySQLPacketEOF) {
            // do nothing
          } else if (payload is MySQLPacketColumnCount) {
            state = 1;
            colsCount = payload.columnCount.toInt();
            return;
          } else if (payload is MySQLColumnDefinitionPacket) {
            colDefs.add(payload);
            if (colDefs.length == colsCount) {
              state = 2;
            }
          } else if (payload is MySQLResultSetRowPacket) {
            assert(iterable == false);
            resultSetRows.add(payload);
          } else {
            completer.completeError(
              MySQLClientException(
                "Unexpected payload received in response to COMM_QUERY request",
              ),
              StackTrace.current,
            );
            _forceClose();
            return;
          }
        }
      } catch (e) {
        completer.completeError(e, StackTrace.current);
        _forceClose();
      }
    };

    _socket.add(packet.encode());

    final futureResult = completer.future;
    if (queryTimeout != null) {
      return futureResult.timeout(
        queryTimeout,
        onTimeout: () {
          throw MySQLClientException("Query timed out after $queryTimeout");
        },
      );
    } else {
      return futureResult;
    }
  }

  /// Execute [callback] inside database transaction
  ///
  /// If MySQLClientException is thrown inside [callback] function, transaction is rolled back
  Future<T> transactional<T>(
    FutureOr<T> Function(MySQLConnection conn) callback,
  ) async {
    // prevent double transaction
    if (_inTransaction) {
      throw MySQLClientException("Already in transaction");
    }
    _inTransaction = true;

    try {
      await execute("START TRANSACTION");
      try {
        final result = await callback(this);
        await execute("COMMIT");
        return result;
      } catch (_) {
        try {
          await execute("ROLLBACK");
        } catch (_) {
          _forceClose();
        }
        rethrow;
      }
    } finally {
      _inTransaction = false;
    }
  }

  String _substitureParams(String query, Map<String, dynamic> params) {
    // convert params to string
    Map<String, String> convertedParams = {};

    for (final param in params.entries) {
      String value;

      if (param.value == null) {
        value = "NULL";
      } else if (param.value is String) {
        value = "'${_escapeString(param.value)}'";
      } else if (param.value is num) {
        value = param.value.toString();
      } else if (param.value is bool) {
        value = param.value ? "TRUE" : "FALSE";
      } else {
        value = "'${_escapeString(param.value.toString())}'";
      }

      convertedParams[param.key] = value;
    }

    // find all :placeholders, which can be substituted
    final pattern = RegExp(r":(\w+)");

    final matches = pattern.allMatches(query).where((match) {
      final subString = query.substring(0, match.start);

      int count = "'".allMatches(subString).length;
      if (count > 0 && count.isOdd) {
        return false;
      }

      count = '"'.allMatches(subString).length;
      if (count > 0 && count.isOdd) {
        return false;
      }

      return true;
    }).toList();

    int lengthShift = 0;

    for (final match in matches) {
      final paramName = match.group(1);

      // check param exists
      if (false == convertedParams.containsKey(paramName)) {
        throw MySQLClientException(
          "There is no parameter with name: $paramName",
        );
      }

      final newQuery = query.replaceFirst(
        match.group(0)!,
        convertedParams[paramName]!,
        match.start + lengthShift,
      );

      lengthShift += newQuery.length - query.length;
      query = newQuery;
    }

    return query;
  }

  /// Prepares given [query]
  ///
  /// Returns [PreparedStmt] which can be used to execute prepared statement multiple times with different parameters
  /// See [PreparedStmt.execute]
  /// You shoud call [PreparedStmt.deallocate] when you don't need prepared statement anymore to prevent memory leaks
  ///
  /// Pass [iterable] true if you want to iterable result set. See [execute] for details
  Future<PreparedStmt> prepare(String query, [bool iterable = false]) async {
    if (!_connected) {
      throw MySQLClientException("Can not prepare stmt: connection closed");
    }

    // wait for ready state
    if (_state != _MySQLConnectionState.connectionEstablished) {
      await _waitForState(_MySQLConnectionState.connectionEstablished)
          .timeout(Duration(milliseconds: _timeoutMs));
    }

    _state = _MySQLConnectionState.waitingCommandResponse;

    final payload = MySQLPacketCommStmtPrepare(query: query);

    final packet = MySQLPacket(
      sequenceID: 0,
      payload: payload,
      payloadLength: 0,
    );

    final completer = Completer<PreparedStmt>();
    _abortPending = (error) {
      if (!completer.isCompleted) completer.completeError(error);
    };

    /**
     * 0 - initial
     * 1 - first packet decoded
     * 2 - eof decoded
     */
    int state = 0;
    int numOfEofPacketsParsed = 0;
    MySQLPacketStmtPrepareOK? preparedPacket;

    _responseCallback = (data) async {
      try {
        MySQLPacket? packet;
        switch (state) {
          case 0:
            packet = MySQLPacket.decodeCommPrepareStmtResponsePacket(data);
            state = 1;
            break;
          default:
            packet = null;

            if (MySQLPacket.detectPacketType(data) ==
                MySQLGenericPacketType.eof) {
              numOfEofPacketsParsed++;

              var done = false;

              assert(preparedPacket != null);

              if (preparedPacket!.numOfCols > 0 &&
                  preparedPacket!.numOfParams > 0) {
                // there should be two EOF packets in this case
                if (numOfEofPacketsParsed == 2) {
                  done = true;
                }
              } else {
                // there should be only one EOF packet otherwise
                done = true;
              }

              if (done) {
                state = 2;

                completer.complete(
                  PreparedStmt._(
                    preparedPacket: preparedPacket!,
                    connection: this,
                    iterable: iterable,
                  ),
                );

                _state = _MySQLConnectionState.connectionEstablished;

                return;
              }
            }

            break;
        }

        if (packet != null) {
          final payload = packet.payload;

          if (payload is MySQLPacketStmtPrepareOK) {
            preparedPacket = payload;
          } else if (payload is MySQLPacketError) {
            completer.completeError(
              MySQLServerException(payload.errorMessage, payload.errorCode),
            );
            _state = _MySQLConnectionState.connectionEstablished;
            return;
          } else {
            completer.completeError(
              MySQLClientException(
                "Unexpected payload received in response to COMM_STMT_PREPARE request",
              ),
              StackTrace.current,
            );
            _forceClose();
            return;
          }
        }
      } catch (e) {
        completer.completeError(e, StackTrace.current);
        _forceClose();
      }
    };

    _socket.add(packet.encode());

    return completer.future;
  }

  Future<IResultSet> _executePreparedStmt(
    PreparedStmt stmt,
    List<dynamic> params,
    bool iterable,
  ) async {
    if (!_connected) {
      throw MySQLClientException(
        "Can not execute prepared stmt: connection closed",
      );
    }

    // wait for ready state
    if (_state != _MySQLConnectionState.connectionEstablished) {
      await _waitForState(_MySQLConnectionState.connectionEstablished)
          .timeout(Duration(milliseconds: _timeoutMs));
    }

    _state = _MySQLConnectionState.waitingCommandResponse;
    List<MySQLColumnType?> paramTypes = [];
    for (final param in params) {
      paramTypes.add(_determineParamType(param));
    }
    final payload = MySQLPacketCommStmtExecute(
      stmtID: stmt._preparedPacket.stmtID,
      params: params,
      paramTypes: paramTypes,
    );

    final packet = MySQLPacket(
      sequenceID: 0,
      payload: payload,
      payloadLength: 0,
    );

    final completer = Completer<IResultSet>();

    /**
     * 0 - initial
     * 1 - columnCount decoded
     * 2 - columnDefs parsed
     * 3 - eofParsed
     * 4 - rowsParsed
     */
    int state = 0;
    int colsCount = 0;
    List<MySQLColumnDefinitionPacket> colDefs = [];
    List<MySQLBinaryResultSetRowPacket> resultSetRows = [];

    // support for iterable result set
    IterablePreparedStmtResultSet? iterableResultSet;
    StreamSink<ResultSetRow>? sink;
    _abortPending = (error) {
      if (!completer.isCompleted) {
        completer.completeError(error);
      } else if (sink != null && state != 4) {
        sink!.addError(error);
        unawaited(sink!.close());
      }
    };

    _responseCallback = (data) async {
      try {
        MySQLPacket? packet;

        switch (state) {
          case 0:
            // if packet is OK packet, there is no data
            if (MySQLPacket.detectPacketType(data) ==
                MySQLGenericPacketType.ok) {
              final okPacket = MySQLPacket.decodeGenericPacket(data);
              _state = _MySQLConnectionState.connectionEstablished;

              completer.complete(
                EmptyResultSet(okPacket: okPacket.payload as MySQLPacketOK),
              );

              return;
            }

            packet = MySQLPacket.decodeColumnCountPacket(data);
            break;
          case 1:
            packet = MySQLPacket.decodeColumnDefPacket(data);
            break;
          case 2:
            packet = MySQLPacket.decodeGenericPacket(data);
            if (packet.isEOFPacket()) {
              state = 3;
            } else if (packet.isErrorPacket()) {
              final errorPayload = packet.payload as MySQLPacketError;
              completer.completeError(
                MySQLServerException(
                  errorPayload.errorMessage,
                  errorPayload.errorCode,
                ),
              );
              _state = _MySQLConnectionState.connectionEstablished;
              return;
            } else {
              completer.completeError(
                MySQLClientException("Unexcpected packet type"),
                StackTrace.current,
              );
              _forceClose();
              return;
            }
            break;
          case 3:
            if (iterable) {
              if (iterableResultSet == null) {
                iterableResultSet = IterablePreparedStmtResultSet._(
                  columns: colDefs,
                );

                sink = iterableResultSet!._sink;
                completer.complete(iterableResultSet);
              }

              // check eof
              if (MySQLPacket.detectPacketType(data) ==
                  MySQLGenericPacketType.eof) {
                state = 4;

                _state = _MySQLConnectionState.connectionEstablished;
                await sink!.close();
                return;
              }

              packet = MySQLPacket.decodeBinaryResultSetRowPacket(
                data,
                colDefs,
              );
              final values =
                  (packet.payload as MySQLBinaryResultSetRowPacket).values;
              sink!.add(ResultSetRow._(colDefs: colDefs, values: values));
              packet = null;
              break;
            } else {
              // check eof
              if (MySQLPacket.detectPacketType(data) ==
                  MySQLGenericPacketType.eof) {
                state = 4;

                final resultSetPacket = MySQLPacketBinaryResultSet(
                  columnCount: BigInt.from(colsCount),
                  columns: colDefs,
                  rows: resultSetRows,
                );

                _state = _MySQLConnectionState.connectionEstablished;

                completer.complete(
                  PreparedStmtResultSet._(resultSetPacket: resultSetPacket),
                );

                return;
              }

              packet = MySQLPacket.decodeBinaryResultSetRowPacket(
                data,
                colDefs,
              );

              break;
            }
        }

        if (packet != null) {
          final payload = packet.payload;

          if (payload is MySQLPacketError) {
            completer.completeError(
              MySQLServerException(payload.errorMessage, payload.errorCode),
            );
            _state = _MySQLConnectionState.connectionEstablished;
            return;
          } else if (payload is MySQLPacketOK || payload is MySQLPacketEOF) {
            // do nothing
          } else if (payload is MySQLPacketColumnCount) {
            state = 1;
            colsCount = payload.columnCount.toInt();
            return;
          } else if (payload is MySQLColumnDefinitionPacket) {
            colDefs.add(payload);
            if (colDefs.length == colsCount) {
              state = 2;
            }
          } else if (payload is MySQLBinaryResultSetRowPacket) {
            resultSetRows.add(payload);
          } else {
            completer.completeError(
              MySQLClientException(
                "Unexpected payload received in response to COMM_QUERY request",
              ),
              StackTrace.current,
            );
            _forceClose();
            return;
          }
        }
      } catch (e) {
        completer.completeError(e, StackTrace.current);
        _forceClose();
      }
    };

    _socket.add(packet.encode());

    return completer.future;
  }

  MySQLColumnType? _determineParamType(dynamic param) {
    if (param == null) {
      return MySQLColumnType.nullType;
    } else if (param is int) {
      // Choose the right way, no courage.
      if (param >= -128 && param <= 127) {
        return MySQLColumnType.tinyType;
      } else if (param >= -32768 && param <= 32767) {
        return MySQLColumnType.shortType;
      } else if (param >= -2147483648 && param <= 2147483647) {
        return MySQLColumnType.longType;
      } else {
        return MySQLColumnType.longLongType;
      }
    } else if (param is double) {
      return MySQLColumnType.doubleType;
    } else if (param is String) {
      // There could be additional logic to differentiate between varStringType and stringType

      return MySQLColumnType.varStringType;
    } else if (param is DateTime) {
      return MySQLColumnType.dateTimeType;
    } else if (param is bool) {
      // Boolean values ​​are usually represented as TINYINT(1)

      return MySQLColumnType.tinyType;
    } else if (param is Uint8List) {
      // Choose BLOB type based on data size
      final len = param.length;
      if (len <= 255) {
        return MySQLColumnType.tinyBlobType;
      } else if (len <= 65535) {
        return MySQLColumnType.mediumBlobType;
      } else if (len <= 16777215) {
        return MySQLColumnType.longBlobType;
      } else {
        return MySQLColumnType.blobType;
      }
    } else if (param is Map || param is List) {
      return MySQLColumnType.jsonType;
    } else {
      throw MySQLClientException(
        "Unsupported parameter type: ${param.runtimeType}",
      );
    }
  }

  Future<void> _deallocatePreparedStmt(PreparedStmt stmt) async {
    if (!_connected) {
      throw MySQLClientException("Can not execute query: connection closed");
    }

    // wait for ready state
    if (_state != _MySQLConnectionState.connectionEstablished) {
      await _waitForState(_MySQLConnectionState.connectionEstablished)
          .timeout(Duration(milliseconds: _timeoutMs));
    }

    final payload = MySQLPacketCommStmtClose(
      stmtID: stmt._preparedPacket.stmtID,
    );

    final packet = MySQLPacket(
      sequenceID: 0,
      payload: payload,
      payloadLength: 0,
    );

    _socket.add(packet.encode());
  }

  String _escapeString(String value) {
    value = value.replaceAll(r"\", r'\\');
    value = value.replaceAll(r"'", r"''");
    return value;
  }

  /// Close this connection gracefully
  ///
  /// This is an error to use this connection after connection has been closed
  Future<void> close() async {
    final packet = MySQLPacket(
      sequenceID: 0,
      payload: MySQLPacketCommQuit(),
      payloadLength: 0,
    );

    if (_state != _MySQLConnectionState.connectionEstablished) {
      throw MySQLClientException(
        "Can not close connection. Connection state is not in connectionEstablished state",
      );
    }

    _socket.add(packet.encode());
    _state = _MySQLConnectionState.quitCommandSend;

    await _closeSocketAndCallHandlers();
  }

  Future<void> _closeSocketAndCallHandlers() async {
    if (_socketSubscription != null) {
      await _socketSubscription!.cancel();
    }

    await _socket.flush();
    await Future.delayed(Duration(milliseconds: 10));
    await _socket.close();
    _socket.destroy();

    _incompleteBufferData.clear();

    _connected = false;
    _state = _MySQLConnectionState.closed;

    for (var element in _onCloseCallbacks) {
      element();
    }

    _onCloseCallbacks.clear();
    _responseCallback = null;
    _abortPending = null;
    _inTransaction = false;
    _incompleteBufferData.clear();
    _lastError = null;
  }

  /// Closes the connection immediately and fails any in-flight operation.
  void abort() => _forceClose();

  void _forceClose() {
    _abortPending?.call(MySQLClientException('Connection closed'));
    _abortPending = null;
    if (_socketSubscription != null) {
      _socketSubscription!.cancel();
    }

    _socket.destroy();
    _incompleteBufferData.clear();

    _connected = false;
    _state = _MySQLConnectionState.closed;

    for (var element in _onCloseCallbacks) {
      element();
    }

    _onCloseCallbacks.clear();
    _responseCallback = null;
    _inTransaction = false;
    _incompleteBufferData.clear();
    _lastError = null;
  }

  Future<void> _waitForState(_MySQLConnectionState state) async {
    if (_state == state) {
      return;
    }

    await Future.doWhile(() async {
      if (_state == state) {
        return false;
      }
      if (_state == _MySQLConnectionState.closed) {
        throw MySQLClientException('Connection closed');
      }

      await Future.delayed(Duration(microseconds: 100));
      return true;
    });
  }

  /// Checks if query is store procedure call
  bool isStoreProcedureQuery(String query) {
    return query.trim().toUpperCase().startsWith('CALL');
  }
}

/// Base class to represent result of calling [MySQLConnection.execute] and [PreparedStmt.execute]
abstract class IResultSet
    with IterableMixin<IResultSet>
    implements Iterator<IResultSet>, Iterable<IResultSet> {
  /// Number of colums in this result if any
  int get numOfColumns;

  /// Number of rows in this result if any (unavailable for iterable results)
  int get numOfRows;

  /// Number of affected rows
  BigInt get affectedRows;

  /// Last insert ID
  BigInt get lastInsertID;

  /// Next result set, if any.
  /// Prepared statements and iterable result sets does not supprot this
  IResultSet? next;

  IResultSet? _current;

  @override
  Iterator<IResultSet> get iterator => this;

  @override
  IResultSet get current {
    if (_current != null) {
      return _current!;
    } else {
      throw RangeError("Trying to access past the end value");
    }
  }

  @override
  bool moveNext() {
    if (_current == null) {
      _current = this;
      return true;
    } else {
      if (_current!.next != null) {
        _current = _current!.next;
        return true;
      } else {
        return false;
      }
    }
  }

  /// Provides access to data rows (unavailable for iterable results)
  Iterable<ResultSetRow> get rows;

  /// Use [cols] to get info about returned columns
  Iterable<ResultSetColumn> get cols;

  /// Provides Stream like access to data rows. Use [rowsStream] to get rows from iterable results
  Stream<ResultSetRow> get rowsStream => Stream.fromIterable(rows);
}

/// Represents result of [MySQLConnection.execute] method
class ResultSet extends IResultSet {
  final MySQLPacketResultSet _resultSetPacket;

  ResultSet._({required MySQLPacketResultSet resultSetPacket})
      : _resultSetPacket = resultSetPacket;

  @override
  int get numOfColumns => _resultSetPacket.columns.length;

  @override
  int get numOfRows => _resultSetPacket.rows.length;

  @override
  BigInt get affectedRows => BigInt.zero;

  @override
  BigInt get lastInsertID => BigInt.zero;

  @override
  Iterable<ResultSetRow> get rows sync* {
    for (final row in _resultSetPacket.rows) {
      yield ResultSetRow._(
        colDefs: _resultSetPacket.columns,
        values: row.values,
      );
    }
  }

  @override
  Iterable<ResultSetColumn> get cols {
    return _resultSetPacket.columns.map(
      (e) =>
          ResultSetColumn(name: e.name, type: e.type, length: e.columnLength),
    );
  }
}

/// Represents result of [MySQLConnection.execute] method when passing iterable = true
class IterableResultSet with IterableMixin<IResultSet> implements IResultSet {
  final List<MySQLColumnDefinitionPacket> _columns;
  late StreamController<ResultSetRow> _controller;
  void Function(bool completed)? _onConsumed;

  /// Called when a pooled result stream completes or is cancelled.
  void onConsumed(void Function(bool completed) callback) {
    _onConsumed = callback;
  }

  IterableResultSet._({required List<MySQLColumnDefinitionPacket> columns})
      : _columns = columns {
    _controller = StreamController();
  }

  @override
  IResultSet? get next => throw UnimplementedError();

  @override
  set next(val) => throw UnimplementedError();

  @override
  Iterator<IResultSet> get iterator => throw UnimplementedError();

  @override
  IResultSet? _current;

  @override
  IResultSet get current => throw UnimplementedError();

  @override
  bool moveNext() => throw UnimplementedError();

  StreamSink<ResultSetRow> get _sink => _controller.sink;

  @override
  Stream<ResultSetRow> get rowsStream async* {
    var completed = false;
    try {
      yield* _controller.stream;
      completed = true;
    } finally {
      _onConsumed?.call(completed);
      _onConsumed = null;
    }
  }

  @override
  int get numOfColumns => _columns.length;

  @override
  int get numOfRows => throw MySQLClientException(
        "numOfRows is not implemented for IterableResultSet",
      );

  @override
  BigInt get affectedRows => BigInt.zero;

  @override
  BigInt get lastInsertID => BigInt.zero;

  @override
  Iterable<ResultSetColumn> get cols {
    return _columns.map(
      (e) =>
          ResultSetColumn(name: e.name, type: e.type, length: e.columnLength),
    );
  }

  @override
  Iterable<ResultSetRow> get rows => throw MySQLClientException(
        "Use rowsStream to get rows from IterableResultSet",
      );
}

/// Represents result of [PreparedStmt.execute] method
class PreparedStmtResultSet extends IResultSet {
  final MySQLPacketBinaryResultSet _resultSetPacket;

  PreparedStmtResultSet._({required MySQLPacketBinaryResultSet resultSetPacket})
      : _resultSetPacket = resultSetPacket;

  @override
  int get numOfColumns => _resultSetPacket.columns.length;

  @override
  int get numOfRows => _resultSetPacket.rows.length;

  @override
  BigInt get affectedRows => BigInt.zero;

  @override
  BigInt get lastInsertID => BigInt.zero;

  @override
  Iterable<ResultSetRow> get rows sync* {
    for (final row in _resultSetPacket.rows) {
      yield ResultSetRow._(
        colDefs: _resultSetPacket.columns,
        values: row.values,
      );
    }
  }

  @override
  Iterable<ResultSetColumn> get cols {
    return _resultSetPacket.columns.map(
      (e) =>
          ResultSetColumn(name: e.name, type: e.type, length: e.columnLength),
    );
  }
}

/// Represents result of [PreparedStmt.execute] method when using iterable = true
class IterablePreparedStmtResultSet extends IResultSet {
  final List<MySQLColumnDefinitionPacket> _columns;
  late StreamController<ResultSetRow> _controller;

  IterablePreparedStmtResultSet._({
    required List<MySQLColumnDefinitionPacket> columns,
  }) : _columns = columns {
    _controller = StreamController();
  }

  StreamSink<ResultSetRow> get _sink => _controller.sink;

  @override
  int get numOfColumns => _columns.length;

  @override
  int get numOfRows => throw MySQLClientException(
        "numOfRows is not implemented for IterableResultSet",
      );

  @override
  BigInt get affectedRows => BigInt.zero;

  @override
  BigInt get lastInsertID => BigInt.zero;

  @override
  Iterable<ResultSetRow> get rows => throw MySQLClientException(
        "Use rowsStream to get rows from IterablePreparedStmtResultSet",
      );

  @override
  Stream<ResultSetRow> get rowsStream => _controller.stream;

  @override
  Iterable<ResultSetColumn> get cols {
    return _columns.map(
      (e) =>
          ResultSetColumn(name: e.name, type: e.type, length: e.columnLength),
    );
  }
}

/// Represents empty result set
class EmptyResultSet extends IResultSet {
  final MySQLPacketOK _okPacket;

  EmptyResultSet({required MySQLPacketOK okPacket}) : _okPacket = okPacket;

  @override
  int get numOfColumns => 0;

  @override
  int get numOfRows => 0;

  @override
  BigInt get affectedRows => _okPacket.affectedRows;

  @override
  BigInt get lastInsertID => _okPacket.lastInsertID;

  @override
  Iterable<ResultSetRow> get rows => List<ResultSetRow>.empty();

  @override
  Iterable<ResultSetColumn> get cols => List<ResultSetColumn>.empty();
}

/// Represents result set row data
class ResultSetRow {
  final List<MySQLColumnDefinitionPacket> _colDefs;
  final List<dynamic> _values;

  ResultSetRow._({
    required List<MySQLColumnDefinitionPacket> colDefs,
    required List<dynamic> values,
  })  : _colDefs = colDefs,
        _values = values;

  /// Get number of columns for this row
  int get numOfColumns => _colDefs.length;

  /// Get column data by column index (starting form 0)
  dynamic colAt(int colIndex) {
    if (colIndex >= _values.length) {
      throw MySQLClientException("Column index is out of range");
    }

    final value = _values[colIndex];

    return value;
  }

  /// Same as [colAt] but performs conversion of string data, into provided type [T], if possible
  ///
  /// Conversion is "typesafe", meaning that actual MySQL column type will be checked,
  /// to decide is it possible to make such a conversion
  ///
  /// Throws [MySQLClientException] if conversion is not possible
  T? typedColAt<T>(int colIndex) {
    final value = colAt(colIndex);
    final colDef = _colDefs[colIndex];

    return colDef.type.convertStringValueToProvidedType<T>(
      value,
      colDef.columnLength,
    );
  }

  /// Get column data by column name
  dynamic colByName(String columnName) {
    final colIndex = _colDefs.indexWhere(
      (element) => element.name.toLowerCase() == columnName.toLowerCase(),
    );

    if (colIndex == -1) {
      throw MySQLClientException("There is no column with name: $columnName");
    }

    if (colIndex >= _values.length) {
      throw MySQLClientException("Column index is out of range");
    }

    final value = _values[colIndex];

    return value;
  }

  /// Same as [colByName] but performs conversion of string data, into provided type [T], if possible
  ///
  /// Conversion is "typesafe", meaning that actual MySQL column type will be checked,
  /// to decide is it possible to make such a conversion
  ///
  /// Throws [MySQLClientException] if conversion is not possible
  T? typedColByName<T>(String columnName) {
    final value = colByName(columnName);

    final colIndex = _colDefs.indexWhere(
      (element) => element.name.toLowerCase() == columnName.toLowerCase(),
    );

    final colDef = _colDefs[colIndex];

    return colDef.type.convertStringValueToProvidedType<T>(
      value,
      colDef.columnLength,
    );
  }

  /// Get data for all columns
  Map<String, dynamic> assoc() {
    final result = <String, dynamic>{};

    int colIndex = 0;

    for (final colDef in _colDefs) {
      result[colDef.name] = _values[colIndex];
      colIndex++;
    }

    return result;
  }

  /// Same as [assoc] but detects best dart type for columns, and converts string data into appropriate types
  Map<String, dynamic> typedAssoc() {
    final result = <String, dynamic>{};

    int colIndex = 0;

    for (final colDef in _colDefs) {
      final value = _values[colIndex];

      if (value == null) {
        result[colDef.name] = null;
        colIndex++;
        continue;
      }

      final dartType = colDef.type.getBestMatchDartType(colDef.columnLength);

      dynamic decodedValue;

      switch (dartType) {
        case int:
          decodedValue = int.parse(value);
          break;
        case double:
          decodedValue = double.parse(value);
          break;
        case num:
          decodedValue = num.parse(value);
          break;
        case bool:
          decodedValue = int.parse(value) > 0;
          break;
        case DateTime:
          decodedValue = DateTime.parse(value);
          break;
        case String:
          decodedValue = value;
          break;
        default:
          decodedValue = value;
          break;
      }

      result[colDef.name] = decodedValue;

      colIndex++;
    }

    return result;
  }
}

/// Represents column definition
class ResultSetColumn {
  String name;
  MySQLColumnType type;
  int length;

  ResultSetColumn({
    required this.name,
    required this.type,
    required this.length,
  });
}

/// Prepared statement class
class PreparedStmt {
  final MySQLPacketStmtPrepareOK _preparedPacket;
  final MySQLConnection _connection;
  final bool _iterable;
  void Function()? _onDeallocate;
  bool _deallocated = false;

  /// Registers the release of the pooled connection owned by this statement.
  void onDeallocate(void Function() callback) {
    _onDeallocate = callback;
  }

  PreparedStmt._({
    required MySQLPacketStmtPrepareOK preparedPacket,
    required MySQLConnection connection,
    required bool iterable,
  })  : _preparedPacket = preparedPacket,
        _connection = connection,
        _iterable = iterable;

  int get numOfParams => _preparedPacket.numOfParams;

  /// Executes this prepared statement with given [params]
  Future<IResultSet> execute(List<dynamic> params) async {
    if (_deallocated) {
      throw MySQLClientException('Prepared statement is closed');
    }
    if (numOfParams != params.length) {
      throw MySQLClientException(
        "Can not execute prepared stmt: number of passed params != number of prepared params",
      );
    }

    return _connection._executePreparedStmt(this, params, _iterable);
  }

  /// Deallocates this prepared statement
  ///
  /// Use this method to prevent memory leaks for long running connections
  /// All prepared statements are automatically deallocated by database when connection is closed
  Future<void> deallocate() async {
    if (_deallocated) return;
    _deallocated = true;
    try {
      await _connection._deallocatePreparedStmt(this);
    } catch (_) {
      if (_onDeallocate != null) {
        _onDeallocate = null;
        _connection.abort();
      }
      rethrow;
    } finally {
      _onDeallocate?.call();
      _onDeallocate = null;
    }
  }
}
