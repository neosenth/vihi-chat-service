import 'dart:convert';
import 'dart:typed_data';

import 'package:connectrpc/connect.dart' as rpc;
import 'package:connectrpc/http2.dart' as rpc_http2;
import 'package:connectrpc/protocol/connect.dart' as rpc_connect;
import 'package:http/http.dart' as http;
import 'package:shared_preferences/shared_preferences.dart';

import '../config/app_config.dart';
import '../models/chat_models.dart';

/// Chat API wrapper that uses ConnectRPC (JSON codec).
///
/// - Unary calls use Connect RPC procedures (no REST JSON hand-rolling).
/// - Realtime events are handled by `RealtimeService` via `MessageStream`.
class ChatService {
  static Map<String, dynamic> _emptyMap() => <String, dynamic>{};

  // Unary specs
  static const _getConversationsSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/GetConversations',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _getOrCreateConversationSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/GetOrCreateConversation',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _sendMessageSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/SendMessage',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _getMessagesSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/GetMessages',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _markAsReadSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/MarkAsRead',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _deleteMessageSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/DeleteMessage',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _getUnreadCountsSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/GetUnreadCounts',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _initiateMediaUploadSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/InitiateMediaUpload',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _confirmMediaUploadSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/ConfirmMediaUpload',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );
  static const _searchUsersSpec = rpc.Spec<Map<String, dynamic>, Map<String, dynamic>>(
    '/chat.v1.ChatService/SearchUsers',
    rpc.StreamType.unary,
    _emptyMap,
    _emptyMap,
  );

  rpc_connect.Transport? _transport;
  String? _currentUserId;
  String? _currentUsername;

  ChatService() {
    _loadCurrentUser();
  }

  Future<void> _loadCurrentUser() async {
    final prefs = await SharedPreferences.getInstance();
    final userId = prefs.getString('user_id');
    final username = prefs.getString('username');
    // Keep headers consistent with presence/user ids in DB.
    _currentUserId = userId;
    _currentUsername = username;
  }

  rpc.Headers _headers() {
    final headers = rpc.Headers();
    if (_currentUserId != null && _currentUserId!.isNotEmpty) {
      headers['X-User-ID'] = _currentUserId!;
    }
    return headers;
  }

  rpc_connect.Transport _getOrCreateTransport() {
    return _transport ??= rpc_connect.Transport(
      baseUrl: AppConfig.apiBaseUrl,
      codec: const _JsonMapCodec(),
      httpClient: rpc_http2.createHttpClient(),
    );
  }

  rpc.Client _client() => rpc.Client(_getOrCreateTransport());

  String? get currentUserId => _currentUserId;
  String? get currentUsername => _currentUsername;

  Future<List<Conversation>> getConversations({int limit = 20, int offset = 0}) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) return [];

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _getConversationsSpec,
      {
        'pagination': {
          'limit': limit,
          'offset': offset,
        },
      },
      headers: _headers(),
    );

    final list = (data['conversations'] as List?) ?? const [];
    return list.map((c) => _conversationFromJson(_asMap(c))).toList();
  }

  Future<List<User>> searchUsers(String query, {int limit = 20}) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) return [];

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _searchUsersSpec,
      {
        'query': query.trim(),
        'limit': limit,
      },
      headers: _headers(),
    );

    final list = (data['users'] as List?) ?? const [];
    return list.map((u) {
      final m = _asMap(u);
      return User(
        id: m['id']?.toString() ?? '',
        username: m['username']?.toString() ?? '',
        avatarUrl: (m['avatarUrl'] ?? m['avatar_url'])?.toString(),
        // Presence is pushed via the realtime stream.
        isOnline: false,
      );
    }).where((u) => u.id.isNotEmpty).toList();
  }

  Future<Conversation> getOrCreateConversation(String otherUserId) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) {
      throw Exception('Current user ID is not set. Please log in first.');
    }
    if (otherUserId.isEmpty) {
      throw Exception('Other user ID cannot be empty');
    }

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _getOrCreateConversationSpec,
      {
        'otherUserId': otherUserId,
      },
      headers: _headers(),
    );

    final conv = _asMap(data['conversation']);
    return _conversationFromJson(conv);
  }

  Future<Map<String, dynamic>> initiateMediaUpload({
    required String filename,
    required int fileSize,
    required String contentType,
    required MessageType messageType,
  }) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) {
      throw Exception('Current user ID is not set. Please log in first.');
    }

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _initiateMediaUploadSpec,
      {
        'filename': filename,
        // proto3 JSON int64 is a string
        'fileSize': '$fileSize',
        'contentType': contentType,
        'messageType': _messageTypeToNumber(messageType),
      },
      headers: _headers(),
    );

    final uploadId = data['uploadId']?.toString() ?? data['upload_id']?.toString() ?? '';
    final uploadUrl = data['uploadUrl']?.toString() ?? data['upload_url']?.toString() ?? '';
    if (uploadId.isEmpty || uploadUrl.isEmpty) {
      throw Exception('Invalid response: missing uploadId or uploadUrl');
    }

    return {
      'upload_id': uploadId,
      'upload_url': uploadUrl,
      'headers': Map<String, String>.from(_asMap(data['headers'])),
      'expires_at': data['expiresAt'] ?? data['expires_at'],
    };
  }

  Future<Map<String, dynamic>> confirmMediaUpload({
    required String uploadId,
    required String etag,
  }) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) {
      throw Exception('Current user ID is not set. Please log in first.');
    }

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _confirmMediaUploadSpec,
      {
        'uploadId': uploadId,
        'etag': etag,
      },
      headers: _headers(),
    );

    final mediaUrl = data['mediaUrl']?.toString() ?? data['media_url']?.toString() ?? '';
    if (mediaUrl.isEmpty) {
      throw Exception('Invalid response: missing mediaUrl');
    }

    return {
      'media_url': mediaUrl,
      'thumbnail_url': data['thumbnailUrl'] ?? data['thumbnail_url'],
      'metadata': Map<String, String>.from(_asMap(data['metadata'])),
    };
  }

  Future<Message> sendMessage(
    String conversationId,
    String content, {
    String? mediaUrl,
    String? mediaThumbnailUrl,
    MessageType? messageType,
  }) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) {
      throw Exception('Current user ID is not set. Please log in first.');
    }
    if (conversationId.isEmpty) {
      throw Exception('Invalid conversation ID: cannot be empty');
    }

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _sendMessageSpec,
      {
        'conversationId': conversationId,
        'content': content,
        'messageType': _messageTypeToNumber(messageType ?? MessageType.MESSAGE_TYPE_TEXT),
        if (mediaUrl != null) 'mediaUrl': mediaUrl,
        if (mediaThumbnailUrl != null) 'mediaThumbnailUrl': mediaThumbnailUrl,
      },
      headers: _headers(),
    );

    return _messageFromJson(_asMap(data['message']));
  }

  Future<List<Message>> getMessages(String conversationId, {int limit = 50, int offset = 0}) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) return [];

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _getMessagesSpec,
      {
        'conversationId': conversationId,
        'pagination': {
          'limit': limit,
          'offset': offset,
        },
      },
      headers: _headers(),
    );

    final list = (data['messages'] as List?) ?? const [];
    return list.map((m) => _messageFromJson(_asMap(m))).toList();
  }

  Future<void> markAsRead(String conversationId, String messageId) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) return;

    await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _markAsReadSpec,
      {
        'conversationId': conversationId,
        'messageId': messageId,
      },
      headers: _headers(),
    );
  }

  Future<void> deleteMessage(String messageId) async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) {
      throw Exception('Current user ID is not set. Please log in first.');
    }

    await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _deleteMessageSpec,
      {'messageId': messageId},
      headers: _headers(),
    );
  }

  Future<Map<String, int>> getUnreadCounts() async {
    await _loadCurrentUser();
    if (_currentUserId == null || _currentUserId!.isEmpty) return {};

    final data = await _client().unary<Map<String, dynamic>, Map<String, dynamic>>(
      _getUnreadCountsSpec,
      const {},
      headers: _headers(),
    );

    final m = _asMap(data['unreadCounts'] ?? data['unread_counts']);
    return m.map((k, v) => MapEntry(k.toString(), int.tryParse(v.toString()) ?? 0));
  }

  /// Legacy helper used by some UI flows.
  /// Prefer the realtime presence stream instead.
  Future<bool> getUserOnlineStatus(String userId) async {
    try {
      await _loadCurrentUser();
      final url = Uri.parse('${AppConfig.apiBaseUrl}/api/users/search');
      final response = await http.post(
        url,
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'application/json',
          if (_currentUserId != null) 'X-User-ID': _currentUserId!,
        },
        body: jsonEncode({'query': '', 'limit': 200}),
      );

      if (response.statusCode == 200) {
        final data = jsonDecode(response.body);
        final users = (data['users'] as List?) ?? [];
        for (final user in users) {
          if (user is Map && user['id'] == userId) {
            return user['is_online'] == true;
          }
        }
      }
    } catch (_) {}
    return false;
  }

  /// Helper for parsing messages coming from realtime stream events.
  Message messageFromJsonForRealtime(Map<String, dynamic> json) => _messageFromJson(json);

  Conversation _conversationFromJson(Map<String, dynamic> json) {
    final conversationId = json['id']?.toString() ?? '';
    if (conversationId.isEmpty) {
      throw Exception('Conversation ID is missing in server response');
    }

    return Conversation(
      id: conversationId,
      type: _conversationTypeFromString(json['type']?.toString() ?? 'CONVERSATION_TYPE_DIRECT'),
      participants: (json['participants'] as List?)
              ?.map((p) {
                final pm = _asMap(p);
                final userId = pm['userId']?.toString() ?? pm['user_id']?.toString() ?? '';
                final username = pm['username']?.toString();
                final displayUsername =
                    (username != null && username.isNotEmpty) ? username : (userId.isNotEmpty ? userId : 'User');
                return Participant(
                  userId: userId,
                  username: displayUsername,
                  avatarUrl: (pm['avatarUrl'] ?? pm['avatar_url'])?.toString(),
                );
              })
              .toList() ??
          const [],
      lastMessage: json['lastMessage'] != null
          ? _messageFromJson(_asMap(json['lastMessage']))
          : (json['last_message'] != null ? _messageFromJson(_asMap(json['last_message'])) : null),
      unreadCount: (json['unreadCount'] as num?)?.toInt() ?? (json['unread_count'] as num?)?.toInt() ?? 0,
    );
  }

  Message _messageFromJson(Map<String, dynamic> json) {
    int? createdAtMillis;
    final createdAtRaw = json['createdAt'] ?? json['created_at'];
    if (createdAtRaw != null) {
      if (createdAtRaw is num) {
        createdAtMillis = createdAtRaw.toInt();
      } else {
        createdAtMillis = int.tryParse(createdAtRaw.toString());
      }
    }

    final senderId = (json['senderId'] ?? json['sender_id'] ?? '').toString();

    final mediaUrlRaw = (json['mediaUrl'] ?? json['media_url'])?.toString();
    final mediaThumbRaw = (json['mediaThumbnailUrl'] ?? json['media_thumbnail_url'])?.toString();
    final mediaUrl = (mediaUrlRaw != null && mediaUrlRaw.isNotEmpty) ? AppConfig.normalizeMediaUri(mediaUrlRaw).toString() : null;
    final mediaThumb = (mediaThumbRaw != null && mediaThumbRaw.isNotEmpty) ? AppConfig.normalizeMediaUri(mediaThumbRaw).toString() : null;

    final readBy = (json['readBy'] as List?)?.map((e) => e.toString()).toList() ??
        (json['read_by'] as List?)?.map((e) => e.toString()).toList() ??
        const <String>[];

    return Message(
      id: json['id']?.toString() ?? '',
      conversationId: (json['conversationId'] ?? json['conversation_id'] ?? '').toString(),
      senderId: senderId,
      content: json['content']?.toString() ?? '',
      // Proto3 JSON can represent enums as either strings (e.g. "MESSAGE_TYPE_DOCUMENT")
      // or numbers (e.g. 5). Support both to avoid media messages rendering as plain text.
      messageType: _messageTypeFromJson(json['messageType'] ?? json['message_type']),
      mediaUrl: mediaUrl,
      mediaThumbnailUrl: mediaThumb,
      createdAt: createdAtMillis != null ? DateTime.fromMillisecondsSinceEpoch(createdAtMillis) : DateTime.now(),
      readBy: readBy,
    );
  }

  static Map<String, dynamic> _asMap(Object? v) {
    if (v is Map<String, dynamic>) return v;
    if (v is Map) return Map<String, dynamic>.from(v);
    return const <String, dynamic>{};
  }

  ConversationType _conversationTypeFromString(String type) {
    switch (type) {
      case 'CONVERSATION_TYPE_DIRECT':
        return ConversationType.CONVERSATION_TYPE_DIRECT;
      case 'CONVERSATION_TYPE_GROUP':
        return ConversationType.CONVERSATION_TYPE_GROUP;
      default:
        return ConversationType.CONVERSATION_TYPE_DIRECT;
    }
  }

  MessageType _messageTypeFromJson(Object? raw) {
    // Handle numeric enum values (proto3 JSON allows using numbers).
    if (raw is int) {
      return _messageTypeFromNumber(raw);
    }
    if (raw is num) {
      return _messageTypeFromNumber(raw.toInt());
    }

    final s = (raw ?? '').toString().trim();
    if (s.isEmpty) return MessageType.MESSAGE_TYPE_TEXT;

    // Some transports serialize the enum as a numeric string (e.g. "5").
    final asInt = int.tryParse(s);
    if (asInt != null) {
      return _messageTypeFromNumber(asInt);
    }

    switch (s) {
      case 'MESSAGE_TYPE_TEXT':
        return MessageType.MESSAGE_TYPE_TEXT;
      case 'MESSAGE_TYPE_IMAGE':
        return MessageType.MESSAGE_TYPE_IMAGE;
      case 'MESSAGE_TYPE_VIDEO':
        return MessageType.MESSAGE_TYPE_VIDEO;
      case 'MESSAGE_TYPE_VIDEO_SHARE':
        return MessageType.MESSAGE_TYPE_VIDEO_SHARE;
      case 'MESSAGE_TYPE_DOCUMENT':
        return MessageType.MESSAGE_TYPE_DOCUMENT;
      case 'MESSAGE_TYPE_LOCATION':
        return MessageType.MESSAGE_TYPE_LOCATION;
      // Accept proto enum names for "unspecified" and treat as text.
      case 'MESSAGE_TYPE_UNSPECIFIED':
      case 'MESSAGE_TYPE_UNKNOWN':
      default:
        return MessageType.MESSAGE_TYPE_TEXT;
    }
  }

  MessageType _messageTypeFromNumber(int n) {
    // Must match backend enum order and _messageTypeToNumber().
    switch (n) {
      case 1:
        return MessageType.MESSAGE_TYPE_TEXT;
      case 2:
        return MessageType.MESSAGE_TYPE_IMAGE;
      case 3:
        return MessageType.MESSAGE_TYPE_VIDEO;
      case 4:
        return MessageType.MESSAGE_TYPE_VIDEO_SHARE;
      case 5:
        return MessageType.MESSAGE_TYPE_DOCUMENT;
      case 6:
        return MessageType.MESSAGE_TYPE_LOCATION;
      default:
        return MessageType.MESSAGE_TYPE_TEXT;
    }
  }

  int _messageTypeToNumber(MessageType type) {
    switch (type) {
      case MessageType.MESSAGE_TYPE_TEXT:
        return 1;
      case MessageType.MESSAGE_TYPE_IMAGE:
        return 2;
      case MessageType.MESSAGE_TYPE_VIDEO:
        return 3;
      case MessageType.MESSAGE_TYPE_VIDEO_SHARE:
        return 4;
      case MessageType.MESSAGE_TYPE_DOCUMENT:
        return 5;
      case MessageType.MESSAGE_TYPE_LOCATION:
        return 6;
      case MessageType.MESSAGE_TYPE_UNSPECIFIED:
        return 1;
    }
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
