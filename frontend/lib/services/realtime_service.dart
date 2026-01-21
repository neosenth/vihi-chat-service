import 'dart:async';

import 'package:flutter/widgets.dart';
import 'dart:convert';
import 'dart:typed_data';
import 'package:connectrpc/connect.dart' as rpc;
import 'package:connectrpc/http2.dart' as rpc_http2;
import 'package:connectrpc/protocol/connect.dart' as rpc_connect;
import 'package:shared_preferences/shared_preferences.dart';

import '../config/app_config.dart';

class RealtimeEvent {
  final String type;
  final Map<String, dynamic> data;

  RealtimeEvent(this.type, this.data);
}

class RealtimeService with WidgetsBindingObserver {
  static const _messageStreamSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/MessageStream',
    rpc.StreamType.bidi,
    _emptyMap,
    _emptyMap,
  );

  static Map<String, dynamic> _emptyMap() => <String, dynamic>{};

  rpc_connect.Transport? _transport;
  StreamController<Map<String, dynamic>>? _outgoing;
  StreamSubscription<Map<String, dynamic>>? _incomingSub;
  Timer? _reconnectTimer;
  bool _connecting = false;
  bool _started = false;
  String? _activeUserId;

  final _events = StreamController<RealtimeEvent>.broadcast();
  Stream<RealtimeEvent> get events => _events.stream;

  Future<String> _getUserId() async {
    final prefs = await SharedPreferences.getInstance();
    // IMPORTANT: presence events use user_id. Do not fall back to username,
    // otherwise other clients tracking user_id will never match presence updates.
    return prefs.getString('user_id') ?? '';
  }

  rpc_connect.Transport _getOrCreateTransport() {
    return _transport ??= rpc_connect.Transport(
      baseUrl: AppConfig.apiBaseUrl,
      // Use proto3 JSON so we can operate on Maps (no generated Dart protobuf needed).
      codec: const _JsonMapCodec(),
      httpClient: rpc_http2.createHttpClient(),
    );
  }

  void start() {
    if (_started) return;
    _started = true;
    WidgetsBinding.instance.addObserver(this);
    connect();
  }

  void dispose() {
    if (_started) {
      WidgetsBinding.instance.removeObserver(this);
    }
    _started = false;
    _events.close();
    disconnect();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    // Keep presence accurate: disconnect on background, reconnect on resume.
    if (state == AppLifecycleState.resumed) {
      connect();
    } else if (state == AppLifecycleState.paused || state == AppLifecycleState.detached) {
      disconnect();
    }
  }

  Future<void> connectStream() => connect();

  Future<void> connect() async {
    if (_connecting) return;
    _connecting = true;
    try {
      final userId = await _getUserId();
      if (userId.isEmpty) {
        _connecting = false;
        _scheduleReconnect();
        return;
      }

      // Already connected for this user.
      if (_incomingSub != null && _activeUserId == userId) {
        return;
      }

      // Close existing (switch user / stale channel)
      await disconnect();

      _activeUserId = userId;

      final transport = _getOrCreateTransport();
      final client = rpc.Client(transport);
      final headers = rpc.Headers()..['X-User-ID'] = userId;

      _outgoing = StreamController<Map<String, dynamic>>(sync: true);
      final incoming = client.bidi<Map<String, dynamic>, Map<String, dynamic>>(
        _messageStreamSpec,
        _outgoing!.stream,
        headers: headers,
      );

      _incomingSub = incoming.listen(
        (evt) {
          try {
            _handleChatEvent(evt);
          } catch (_) {
            // Ignore malformed events
          }
        },
        onError: (_) {
          _activeUserId = null;
          _incomingSub = null;
          _outgoing = null;
          _scheduleReconnect();
        },
        onDone: () {
          _activeUserId = null;
          _incomingSub = null;
          _outgoing = null;
          _scheduleReconnect();
        },
      );
    } finally {
      _connecting = false;
    }
  }

  Future<void> disconnect() async {
    _reconnectTimer?.cancel();
    _reconnectTimer = null;

    try {
      await _incomingSub?.cancel();
    } catch (_) {}
    _incomingSub = null;

    try {
      await _outgoing?.close();
    } catch (_) {}
    _outgoing = null;

    _activeUserId = null;
  }

  void _scheduleReconnect() {
    if (_reconnectTimer != null) return;
    _reconnectTimer = Timer(const Duration(seconds: 2), () {
      _reconnectTimer = null;
      connect();
    });
  }

  void sendTyping({
    required String conversationId,
    required bool isTyping,
  }) {
    final uid = _activeUserId;
    if (uid == null || uid.isEmpty) return;
    _send({
      'typing': {
        'conversationId': conversationId,
        'userId': uid,
        'isTyping': isTyping,
      },
    });
  }

  void sendRead({
    required String conversationId,
    required String messageId,
  }) {
    final uid = _activeUserId;
    if (uid == null || uid.isEmpty) return;
    final nowSeconds = DateTime.now().millisecondsSinceEpoch ~/ 1000;
    _send({
      'messageRead': {
        'conversationId': conversationId,
        'messageId': messageId,
        'userId': uid,
        // int64 in proto3 JSON is string
        'readAt': '$nowSeconds',
      },
    });
  }

  void _send(Map<String, dynamic> msg) {
    try {
      final out = _outgoing;
      if (out == null || out.isClosed) return;
      out.add(msg);
    } catch (_) {}
  }

  void _handleChatEvent(Map<String, dynamic> evt) {
    // Incoming ChatEvent (proto3 JSON) oneof:
    // { "messageSent": { "message": {...} } }
    // { "messageRead": {...} }
    // { "typing": {...} }
    // { "presence": {...} }

    if (evt['presence'] case final p?) {
      final m = _asMap(p);
      final userId = m['userId']?.toString() ?? '';
      final isOnline = m['isOnline'] == true;
      final lastSeenAt = _parseInt64(m['lastSeenAt']);
      if (userId.isNotEmpty) {
        _events.add(RealtimeEvent('presence', {
          'userId': userId,
          'isOnline': isOnline,
          if (lastSeenAt != null) 'lastSeenAt': lastSeenAt,
        }));
      }
      return;
    }

    if (evt['typing'] case final t?) {
      final m = _asMap(t);
      _events.add(RealtimeEvent('typing', {
        'conversationId': m['conversationId']?.toString() ?? '',
        'userId': m['userId']?.toString() ?? '',
        'isTyping': m['isTyping'] == true,
      }));
      return;
    }

    if (evt['messageRead'] case final r?) {
      final m = _asMap(r);
      _events.add(RealtimeEvent('read', {
        'conversationId': m['conversationId']?.toString() ?? '',
        'messageId': m['messageId']?.toString() ?? '',
        'userId': m['userId']?.toString() ?? '',
        'readAt': _parseInt64(m['readAt']) ?? m['readAt'],
      }));
      return;
    }

    if (evt['messageSent'] case final s?) {
      final m = _asMap(s);
      final message = m['message'];
      if (message != null) {
        _events.add(RealtimeEvent('message_sent', {
          'message': _asMap(message),
        }));
      }
      return;
    }
  }

  static Map<String, dynamic> _asMap(Object? v) {
    if (v is Map<String, dynamic>) return v;
    if (v is Map) return Map<String, dynamic>.from(v);
    return const <String, dynamic>{};
  }

  static int? _parseInt64(Object? v) {
    if (v is int) return v;
    if (v is num) return v.toInt();
    if (v is String) return int.tryParse(v);
    return null;
  }
}

/// Minimal ConnectRPC JSON codec that works with plain Maps.
/// The server interprets this as proto3 JSON.
class _JsonMapCodec implements rpc.Codec {
  const _JsonMapCodec();

  @override
  String get name => 'json';

  @override
  Uint8List encode(Object message) {
    if (message is! Map) {
      throw ArgumentError('JsonMapCodec expects Map messages');
    }
    return Uint8List.fromList(utf8.encode(jsonEncode(message)));
  }

  @override
  void decode(Uint8List data, Object message) {
    if (message is! Map) {
      throw ArgumentError('JsonMapCodec expects Map output objects');
    }
    final decoded = jsonDecode(utf8.decode(data));
    if (decoded is Map) {
      message
        ..clear()
        ..addAll(Map<String, dynamic>.from(decoded));
    } else {
      message.clear();
    }
  }
}

