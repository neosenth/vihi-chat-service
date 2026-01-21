import 'package:flutter/material.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:shared_preferences/shared_preferences.dart';
import '../providers/chat_provider.dart';
import '../providers/presence_provider.dart';
import '../models/chat_models.dart';
import 'chat_screen.dart';
import 'user_search_screen.dart';

class ConversationsScreen extends ConsumerStatefulWidget {
  const ConversationsScreen({Key? key}) : super(key: key);

  @override
  ConsumerState<ConversationsScreen> createState() => _ConversationsScreenState();
}

class _ConversationsScreenState extends ConsumerState<ConversationsScreen> {
  String? _currentUsername;
  String? _currentUserId;

  @override
  void initState() {
    super.initState();
    _loadCurrentUser();
    // Delay loading to ensure screen is mounted
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (mounted) {
        ref.read(conversationsProvider.notifier).loadConversations();
      }
    });
  }

  Future<void> _loadCurrentUser() async {
    final prefs = await SharedPreferences.getInstance();
    setState(() {
      _currentUsername = prefs.getString('username');
      // Keep identity consistent with realtime presence (user_id only).
      _currentUserId = prefs.getString('user_id');
    });
  }

  @override
  Widget build(BuildContext context) {
    final conversationsState = ref.watch(conversationsProvider);
    final presence = ref.watch(presenceProvider);

    // Track other users (exclude me) so we can show online/offline in the list.
    final me = _currentUserId ?? '';
    final participantsToTrack = conversationsState.conversations
        .expand((c) => c.participants)
        .where((p) => p.userId.isNotEmpty && p.userId != me)
        .toList(growable: false);
    ref.read(presenceProvider.notifier).trackParticipants(participantsToTrack);
    
    return Scaffold(
      appBar: AppBar(
        title: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          mainAxisSize: MainAxisSize.min,
          children: [
            const Text('Chats'),
            if (_currentUsername != null)
              Text(
                'Logged in as: $_currentUsername',
                style: TextStyle(
                  fontSize: 12,
                  color: Colors.white70,
                  fontWeight: FontWeight.normal,
                ),
              ),
          ],
        ),
        actions: [
          IconButton(icon: const Icon(Icons.search), onPressed: () {}),
          PopupMenuButton<String>(
            onSelected: (value) {},
            itemBuilder: (context) => [
              const PopupMenuItem(value: 'New Group', child: Text('New Group')),
              const PopupMenuItem(value: 'Settings', child: Text('Settings')),
            ],
          ),
        ],
      ),
      floatingActionButton: FloatingActionButton(
        onPressed: () => _showNewChatDialog(context),
        child: const Icon(Icons.chat),
      ),
      body: conversationsState.isLoading
          ? const Center(child: CircularProgressIndicator())
          : conversationsState.error != null && conversationsState.conversations.isEmpty
              ? Center(
                  child: Column(
                    mainAxisAlignment: MainAxisAlignment.center,
                    children: [
                      Icon(Icons.error_outline, size: 64, color: Colors.red[300]),
                      const SizedBox(height: 16),
                      Text('Error: ${conversationsState.error}'),
                      const SizedBox(height: 16),
                      ElevatedButton(
                        onPressed: () {
                          ref.read(conversationsProvider.notifier).loadConversations();
                        },
                        child: const Text('Retry'),
                      ),
                    ],
                  ),
                )
              : conversationsState.conversations.isEmpty
                  ? Center(
                      child: Column(
                        mainAxisAlignment: MainAxisAlignment.center,
                        children: [
                          Icon(Icons.chat_bubble_outline, size: 64, color: Colors.grey[400]),
                          const SizedBox(height: 16),
                          Text(
                            'No conversations yet',
                            style: TextStyle(color: Colors.grey[600], fontSize: 16),
                          ),
                          const SizedBox(height: 8),
                          Text(
                            'Tap the + button to start a new chat',
                            style: TextStyle(color: Colors.grey[500], fontSize: 14),
                          ),
                        ],
                      ),
                    )
                  : ListView.builder(
                  itemCount: conversationsState.conversations.length,
                  itemBuilder: (context, index) {
                    final conv = conversationsState.conversations[index];
                    // Get the other participant (not current user)
                    final otherUser = conv.participants.isEmpty
                        ? null
                        : conv.participants.firstWhere(
                            (p) => p.userId != me,
                            orElse: () => conv.participants.first,
                          );
                    // Use username if available, otherwise use user ID, never "Unknown"
                    final displayName = otherUser?.username?.isNotEmpty == true
                        ? otherUser!.username!
                        : (otherUser?.userId?.isNotEmpty == true
                            ? otherUser!.userId!
                            : 'User');
                    final otherId = otherUser?.userId ?? '';
                    final online = (otherId.isNotEmpty && presence.isOnlineByUserId[otherId] == true) ||
                        (displayName.isNotEmpty && presence.isOnlineByUserId[displayName] == true);
                    
                    return ListTile(
                      leading: Stack(
                        children: [
                          CircleAvatar(
                            backgroundImage: otherUser?.avatarUrl != null && otherUser!.avatarUrl!.isNotEmpty
                                ? NetworkImage(otherUser.avatarUrl!)
                                : null,
                            child: otherUser?.avatarUrl == null || otherUser?.avatarUrl?.isEmpty == true
                                ? const Icon(Icons.person)
                                : null,
                          ),
                          if (otherUser?.userId != null && otherUser!.userId.isNotEmpty)
                            Positioned(
                              right: 0,
                              bottom: 0,
                              child: Container(
                                width: 12,
                                height: 12,
                                decoration: BoxDecoration(
                                  color: online ? Colors.green : Colors.grey,
                                  shape: BoxShape.circle,
                                  border: Border.all(color: Colors.white, width: 2),
                                ),
                              ),
                            ),
                        ],
                      ),
                      title: Row(
                        children: [
                          Expanded(child: Text(displayName)),
                          if (otherUser?.userId != null && otherUser!.userId.isNotEmpty)
                            Text(
                              online ? 'Online' : 'Offline',
                              style: TextStyle(
                                fontSize: 12,
                                color: online ? Colors.green : Colors.grey,
                              ),
                            ),
                        ],
                      ),
                      subtitle: Text(conv.lastMessage?.content ?? 'No messages yet'),
                      trailing: conv.unreadCount > 0
                          ? Container(
                              padding: const EdgeInsets.all(8),
                              decoration: BoxDecoration(
                                color: Colors.green,
                                borderRadius: BorderRadius.circular(12),
                              ),
                              child: Text(
                                '${conv.unreadCount}',
                                style: const TextStyle(color: Colors.white, fontSize: 12),
                              ),
                            )
                          : null,
                      onTap: () {
                        Navigator.push(
                          context,
                          MaterialPageRoute(
                            builder: (context) => ChatScreen(
                              conversationId: conv.id,
                              otherUserName: displayName,
                              otherUserId: otherUser?.userId,
                            ),
                          ),
                        );
                      },
                    );
                  },
                ),
    );
  }
  
  void _showNewChatDialog(BuildContext context) async {
    final user = await Navigator.push<User>(
      context,
      MaterialPageRoute(
        builder: (context) => UserSearchScreen(
          onUserSelected: (user) {
            Navigator.pop(context, user);
          },
        ),
      ),
    );

    if (user != null) {
      // Show loading indicator
      if (context.mounted) {
        showDialog(
          context: context,
          barrierDismissible: false,
          builder: (context) => const Center(child: CircularProgressIndicator()),
        );
      }

      // Get or create conversation
      Conversation? conversation;
      String? errorMessage;
      
      try {
        conversation = await ref.read(conversationsProvider.notifier).getOrCreateConversation(user.id);
        
        // Validate conversation
        if (conversation == null) {
          errorMessage = 'Failed to create conversation: conversation is null';
        } else if (conversation.id.isEmpty) {
          errorMessage = 'Failed to create conversation: invalid conversation ID';
          conversation = null;
        }
      } catch (e) {
        errorMessage = 'Error creating conversation: $e';
        conversation = null;
      }
      
      // Get current state to check for errors
      final conversationsState = ref.read(conversationsProvider);

      // Close loading dialog
      if (context.mounted) {
        Navigator.pop(context);
      }

      if (conversation != null && conversation.id.isNotEmpty && context.mounted) {
        // Get the other user's name from conversation or use the selected user
        final convId = conversation.id; // Store in local variable for null safety
        final otherUser = conversation.participants.isNotEmpty
            ? conversation.participants.first
            : null;
        
        // Use the selected user's info if conversation doesn't have it
        final displayName = otherUser?.username ?? user.username;
        final displayUserId = otherUser?.userId ?? user.id;
        
        // Reload conversations to show the new one in the list (async, don't wait)
        ref.read(conversationsProvider.notifier).loadConversations();
        
        // Navigate to chat screen
        Navigator.push(
          context,
          MaterialPageRoute(
            builder: (context) => ChatScreen(
              conversationId: convId,
              otherUserName: displayName.isNotEmpty ? displayName : user.username,
              otherUserId: displayUserId.isNotEmpty ? displayUserId : user.id,
            ),
          ),
        ).then((_) {
          // Reload conversations when returning from chat screen
          if (context.mounted) {
            ref.read(conversationsProvider.notifier).loadConversations();
          }
        });
      } else if (context.mounted) {
        // Show error with more details
        final errorMsg = errorMessage ?? conversationsState.error ?? 'Failed to start conversation';
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(
            content: Text(errorMsg),
            backgroundColor: Colors.red,
            duration: const Duration(seconds: 5),
            action: SnackBarAction(
              label: 'Retry',
              textColor: Colors.white,
              onPressed: () => _showNewChatDialog(context),
            ),
          ),
        );
      }
    }
  }
}
