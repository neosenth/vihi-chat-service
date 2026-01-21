import 'dart:async';

import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:shared_preferences/shared_preferences.dart';
import '../models/chat_models.dart';
import '../services/chat_service.dart';
import '../services/realtime_service.dart';

final chatServiceProvider = Provider<ChatService>((ref) {
  return ChatService();
});

final realtimeServiceProvider = Provider<RealtimeService>((ref) {
  final svc = RealtimeService();
  svc.start();
  ref.onDispose(() => svc.dispose());
  return svc;
});

class ChatState {
  final List<Message> messages;
  final bool isLoading;
  final String? error;
  final bool isTyping;
  final String? typingUserId;
  final bool isOtherUserOnline;

  ChatState({
    this.messages = const [],
    this.isLoading = false,
    this.error,
    this.isTyping = false,
    this.typingUserId,
    this.isOtherUserOnline = false,
  });

  ChatState copyWith({
    List<Message>? messages,
    bool? isLoading,
    String? error,
    bool? isTyping,
    String? typingUserId,
    bool? isOtherUserOnline,
  }) {
    return ChatState(
      messages: messages ?? this.messages,
      isLoading: isLoading ?? this.isLoading,
      error: error ?? this.error,
      isTyping: isTyping ?? this.isTyping,
      typingUserId: typingUserId ?? this.typingUserId,
      isOtherUserOnline: isOtherUserOnline ?? this.isOtherUserOnline,
    );
  }
}

class ChatNotifier extends StateNotifier<ChatState> {
  final ChatService _chatService;
  final RealtimeService _realtime;

  ChatNotifier(this._chatService, this._realtime) : super(ChatState()) {
    _listenRealtime();
  }

  StreamSubscription? _rtSub;
  String? _watchedOtherUserId;

  void watchOtherUser(String? userId) {
    _watchedOtherUserId = userId;
  }

  void _listenRealtime() {
    _rtSub?.cancel();
    _rtSub = _realtime.events.listen((evt) async {
      if (!mounted) return;

      switch (evt.type) {
        case 'presence':
          final userId = evt.data['userId']?.toString() ?? '';
          final isOnline = evt.data['isOnline'] == true;
          if (_watchedOtherUserId != null && userId == _watchedOtherUserId) {
            state = state.copyWith(isOtherUserOnline: isOnline);
          }
          break;

        case 'typing':
          final convId = evt.data['conversationId']?.toString() ?? '';
          final userId = evt.data['userId']?.toString();
          final isTyping = evt.data['isTyping'] == true;
          if (_currentConversationId != null && convId == _currentConversationId) {
            state = state.copyWith(isTyping: isTyping, typingUserId: isTyping ? userId : null);
          }
          break;

        case 'read':
          final msgId = evt.data['messageId']?.toString() ?? '';
          final userId = evt.data['userId']?.toString() ?? '';
          if (msgId.isEmpty || userId.isEmpty) break;
          // Update local message readBy for immediate UI feedback
          final updated = state.messages.map((m) {
            if (m.id != msgId) return m;
            if (m.readBy.contains(userId)) return m;
            return Message(
              id: m.id,
              conversationId: m.conversationId,
              senderId: m.senderId,
              content: m.content,
              messageType: m.messageType,
              mediaUrl: m.mediaUrl,
              mediaThumbnailUrl: m.mediaThumbnailUrl,
              createdAt: m.createdAt,
              readBy: [...m.readBy, userId],
            );
          }).toList();
          state = state.copyWith(messages: updated);
          break;

        case 'message_sent':
          final msg = evt.data['message'];
          if (msg is! Map) break;
          final m = Map<String, dynamic>.from(msg);
          final convId = (m['conversationId'] ?? m['conversation_id'])?.toString() ?? '';
          if (_currentConversationId == null || convId != _currentConversationId) break;
          final message = _chatService.messageFromJsonForRealtime(m);
          // Deduplicate by ID
          final exists = state.messages.any((x) => x.id == message.id);
          if (!exists) {
            // Collapse live location updates (same sid) into one bubble.
            final sid = _liveLocationSessionId(message);
            if (sid != null) {
              final updated = _replaceLastLiveLocation(state.messages, sid, message);
              state = state.copyWith(messages: updated);
            } else {
              state = state.copyWith(messages: [...state.messages, message]);
            }
          }
          break;
      }
    });
  }

  @override
  void dispose() {
    _rtSub?.cancel();
    _rtSub = null;
    super.dispose();
  }

  Future<void> loadMessages(String conversationId) async {
    state = state.copyWith(isLoading: true, error: null);
    try {
      final messages = await _chatService.getMessages(conversationId);
      // Messages are already ordered ASC (oldest to newest) from backend
      state = state.copyWith(messages: _collapseLiveLocations(messages), isLoading: false);
    } catch (e) {
      state = state.copyWith(isLoading: false, error: e.toString());
    }
  }

  Future<void> refreshMessages(String conversationId) async {
    try {
      final messages = await _chatService.getMessages(conversationId);
      // Messages are already ordered ASC (oldest to newest) from backend
      if (!mounted) return;
      final collapsed = _collapseLiveLocations(messages);
      // Only update if messages actually changed to avoid unnecessary rebuilds
      if (collapsed.length != state.messages.length ||
          (collapsed.isNotEmpty && collapsed.last.id != state.messages.lastOrNull?.id)) {
        state = state.copyWith(messages: collapsed);
      }
    } catch (e) {
      // Silent fail on refresh
      print('Error refreshing messages: $e');
    }
  }

  Future<Message?> sendMessage(String conversationId, String content, {String? mediaUrl, String? mediaThumbnailUrl, MessageType? messageType}) async {
    try {
      final message = await _chatService.sendMessage(conversationId, content, mediaUrl: mediaUrl, mediaThumbnailUrl: mediaThumbnailUrl, messageType: messageType);
      if (!mounted) return null;
      // Add new message to the end (newest at bottom) with special handling for live location.
      final sid = _liveLocationSessionId(message);
      if (sid != null) {
        state = state.copyWith(messages: _replaceLastLiveLocation(state.messages, sid, message));
      } else {
        state = state.copyWith(messages: [...state.messages, message]);
      }
      return message;
    } catch (e) {
      if (!mounted) return null;
      state = state.copyWith(error: e.toString());
      return null;
    }
  }

  String? _liveLocationSessionId(Message m) {
    if (m.messageType != MessageType.MESSAGE_TYPE_LOCATION) return null;
    final url = m.mediaUrl;
    if (url == null) return null;
    final uri = Uri.tryParse(url);
    if (uri == null || uri.scheme != 'geo') return null;
    if (uri.queryParameters['live'] != '1') return null;
    final sid = uri.queryParameters['sid'];
    if (sid == null || sid.isEmpty) return null;
    return sid;
  }

  List<Message> _replaceLastLiveLocation(List<Message> messages, String sid, Message replacement) {
    final idx = messages.lastIndexWhere((m) => _liveLocationSessionId(m) == sid);
    if (idx == -1) return [...messages, replacement];
    final next = [...messages];
    next[idx] = replacement;
    return next;
  }

  List<Message> _collapseLiveLocations(List<Message> messages) {
    // Keep only the last message for each live-location session id.
    final lastIndexBySid = <String, int>{};
    for (var i = 0; i < messages.length; i++) {
      final sid = _liveLocationSessionId(messages[i]);
      if (sid != null) lastIndexBySid[sid] = i;
    }
    final out = <Message>[];
    for (var i = 0; i < messages.length; i++) {
      final sid = _liveLocationSessionId(messages[i]);
      if (sid == null || lastIndexBySid[sid] == i) {
        out.add(messages[i]);
      }
    }
    return out;
  }

  Future<void> deleteMessage(String messageId) async {
    try {
      await _chatService.deleteMessage(messageId);
      if (!mounted) return;
      // Remove message from list
      state = state.copyWith(
        messages: state.messages.where((m) => m.id != messageId).toList(),
      );
    } catch (e) {
      if (!mounted) return;
      state = state.copyWith(error: e.toString());
    }
  }

  String? _currentConversationId;
  void connectStream(String conversationId) {
    _currentConversationId = conversationId;
  }

  void disconnectStream() {
    _currentConversationId = null;
  }

  void sendTyping(String conversationId, bool isTyping) {
    _realtime.sendTyping(conversationId: conversationId, isTyping: isTyping);
  }

  void setTyping(bool isTyping, String? userId) {
    if (!mounted) return;
    state = state.copyWith(isTyping: isTyping, typingUserId: userId);
  }

  void setOtherUserOnline(bool isOnline) {
    if (!mounted) return;
    state = state.copyWith(isOtherUserOnline: isOnline);
  }

  Future<void> markMessageAsRead(String conversationId, String messageId) async {
    try {
      await _chatService.markAsRead(conversationId, messageId);
      // Server broadcasts read receipts to participants after persisting.
    } catch (e) {
      // Silently handle errors - connection timeouts are expected if backend is down
      if (!e.toString().contains('Connection timed out') && 
          !e.toString().contains('TimeoutException')) {
        print('Error marking message as read: $e');
      }
    }
  }
  
  Future<String> _getCurrentUserId() async {
    try {
      final prefs = await SharedPreferences.getInstance();
      return prefs.getString('user_id') ?? '';
    } catch (e) {
      return '';
    }
  }

  Future<void> updateOtherUserOnlineStatus(String userId) async {
    try {
      final isOnline = await _chatService.getUserOnlineStatus(userId);
      if (!mounted) return;
      state = state.copyWith(isOtherUserOnline: isOnline);
    } catch (e) {
      print('Error updating online status: $e');
    }
  }
}

final chatProvider = StateNotifierProvider<ChatNotifier, ChatState>((ref) {
  return ChatNotifier(ref.watch(chatServiceProvider), ref.watch(realtimeServiceProvider));
});

class ConversationsState {
  final List<Conversation> conversations;
  final bool isLoading;
  final String? error;

  ConversationsState({
    this.conversations = const [],
    this.isLoading = false,
    this.error,
  });

  ConversationsState copyWith({
    List<Conversation>? conversations,
    bool? isLoading,
    String? error,
  }) {
    return ConversationsState(
      conversations: conversations ?? this.conversations,
      isLoading: isLoading ?? this.isLoading,
      error: error ?? this.error,
    );
  }
}

class ConversationsNotifier extends StateNotifier<ConversationsState> {
  final ChatService _chatService;

  ConversationsNotifier(this._chatService) : super(ConversationsState());

  Future<void> loadConversations() async {
    state = state.copyWith(isLoading: true, error: null);
    try {
      final conversations = await _chatService.getConversations();
      state = state.copyWith(
        conversations: conversations,
        isLoading: false,
      );
    } catch (e) {
      state = state.copyWith(isLoading: false, error: e.toString());
    }
  }

  Future<Conversation?> getOrCreateConversation(String otherUserId) async {
    try {
      final conversation = await _chatService.getOrCreateConversation(otherUserId);
      
      // Add the new conversation to the current list immediately
      final updatedConversations = [conversation, ...state.conversations];
      state = state.copyWith(conversations: updatedConversations);
      
      // Also reload from server to ensure consistency
      await loadConversations();
      
      return conversation;
    } catch (e) {
      state = state.copyWith(error: 'Failed to create conversation: $e');
      return null;
    }
  }
}

final conversationsProvider = StateNotifierProvider<ConversationsNotifier, ConversationsState>((ref) {
  return ConversationsNotifier(ref.watch(chatServiceProvider));
});
