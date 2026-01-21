// TODO: Import generated protobuf types when available
// import 'package:frontend/gen/chat/v1/chat_pb.dart';

enum MessageType {
  MESSAGE_TYPE_UNSPECIFIED,
  MESSAGE_TYPE_TEXT,
  MESSAGE_TYPE_IMAGE,
  MESSAGE_TYPE_VIDEO,
  MESSAGE_TYPE_VIDEO_SHARE,
  MESSAGE_TYPE_DOCUMENT,
  MESSAGE_TYPE_LOCATION,
}

enum ConversationType {
  CONVERSATION_TYPE_UNSPECIFIED,
  CONVERSATION_TYPE_DIRECT,
  CONVERSATION_TYPE_GROUP,
}

class Message {
  final String id;
  final String conversationId;
  final String senderId;
  final String content;
  final MessageType messageType;
  final String? mediaUrl;
  final String? mediaThumbnailUrl;
  final DateTime createdAt;
  final List<String> readBy;
  
  Message({
    required this.id,
    required this.conversationId,
    required this.senderId,
    required this.content,
    required this.messageType,
    this.mediaUrl,
    this.mediaThumbnailUrl,
    required this.createdAt,
    this.readBy = const [],
  });
  
}

class Participant {
  final String userId;
  final String username;
  final String? avatarUrl;
  
  Participant({
    required this.userId,
    required this.username,
    this.avatarUrl,
  });
}

class Conversation {
  final String id;
  final ConversationType type;
  final List<Participant> participants;
  final Message? lastMessage;
  final int unreadCount;
  
  Conversation({
    required this.id,
    required this.type,
    required this.participants,
    this.lastMessage,
    required this.unreadCount,
  });
}

class User {
  final String id;
  final String username;
  final String? avatarUrl;
  final bool isOnline;
  
  User({
    required this.id,
    required this.username,
    this.avatarUrl,
    this.isOnline = false,
  });
}
