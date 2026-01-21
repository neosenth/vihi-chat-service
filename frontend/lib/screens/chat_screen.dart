import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:flutter/material.dart';
import 'package:cached_network_image/cached_network_image.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:image_picker/image_picker.dart';
import 'package:file_picker/file_picker.dart';
import 'package:http/http.dart' as http;
import 'package:url_launcher/url_launcher.dart';
import 'package:path_provider/path_provider.dart';
import 'package:open_filex/open_filex.dart';
import 'package:geolocator/geolocator.dart';
import 'package:flutter_map/flutter_map.dart';
import 'package:latlong2/latlong.dart';
import 'package:uuid/uuid.dart';
import 'package:record/record.dart';
import 'package:path/path.dart' as p;
import '../providers/chat_provider.dart';
import '../providers/presence_provider.dart';
import '../models/chat_models.dart';
import '../config/app_config.dart';
import 'image_preview_screen.dart';
import 'video_preview_screen.dart';

import '../widgets/typing_indicator.dart';
import '../widgets/voice_note_player.dart';

class ChatScreen extends ConsumerStatefulWidget {
  final String conversationId;
  final String? otherUserName;
  final String? otherUserId;
  
  const ChatScreen({
    Key? key,
    required this.conversationId,
    this.otherUserName,
    this.otherUserId,
  }) : super(key: key);
  
  @override
  ConsumerState<ChatScreen> createState() => _ChatScreenState();
}

class _ChatScreenState extends ConsumerState<ChatScreen> {
  final TextEditingController _messageController = TextEditingController();
  final ScrollController _scrollController = ScrollController();
  String? _currentUserId;
  bool _hasInitialized = false;
  int _previousMessageCount = 0;
  String? _lastMarkedReadMessageId;

  StreamSubscription<Position>? _liveLocationSub;
  Timer? _liveLocationStopTimer;

  final AudioRecorder _recorder = AudioRecorder();
  bool _isRecording = false;
  int _recordSeconds = 0;
  Timer? _recordTimer;
  
  @override
  void initState() {
    super.initState();
    _loadCurrentUserId();
    
    // Validate conversation ID before proceeding
    if (widget.conversationId.isEmpty) {
      print('ERROR: ChatScreen initialized with empty conversation ID');
      return;
    }
    
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!mounted || widget.conversationId.isEmpty) return;
      
      ref.read(chatProvider.notifier).loadMessages(widget.conversationId);
      ref.read(chatProvider.notifier).connectStream(widget.conversationId);
      // Watch other user for realtime presence updates (no polling)
      ref.read(chatProvider.notifier).watchOtherUser(widget.otherUserId);
      
      // Start polling for online status (deprecated; realtime used now)
      
      // Scroll to bottom after messages load (newest messages at bottom)
      Future.delayed(const Duration(milliseconds: 800), () {
        if (_scrollController.hasClients && mounted) {
          _scrollController.jumpTo(_scrollController.position.maxScrollExtent);
        }
      });
      
      // Mark latest unread immediately once messages are loaded (handled by listener too)
      
      _hasInitialized = true;
    });
  }

  @override
  void dispose() {
    // Stop message polling when screen is disposed
    ref.read(chatProvider.notifier).disconnectStream();
    _typingTimer?.cancel();
    _onlineStatusTimer?.cancel();
    _liveLocationSub?.cancel();
    _liveLocationStopTimer?.cancel();
    _recordTimer?.cancel();
    _recorder.dispose();
    _messageController.dispose();
    _scrollController.dispose();
    super.dispose();
  }

  Future<void> _loadCurrentUserId() async {
    final prefs = await SharedPreferences.getInstance();
    if (!mounted) return;
    final userId = prefs.getString('user_id');
    if (mounted && userId != null && userId.isNotEmpty) {
      setState(() {
        _currentUserId = userId;
      });
      print('✅ ChatScreen loaded current user ID: $_currentUserId');
    } else {
      print('⚠️ ChatScreen: No user_id found!');
    }
  }

  Future<bool> _confirmSendMedia({
    required File file,
    required String filename,
    required MessageType messageType,
  }) async {
    if (!mounted) return false;
    return await showDialog<bool>(
          context: context,
          builder: (ctx) {
            Widget preview;
            switch (messageType) {
              case MessageType.MESSAGE_TYPE_IMAGE:
                preview = ClipRRect(
                  borderRadius: BorderRadius.circular(12),
                  child: Image.file(
                    file,
                    height: 220,
                    width: 220,
                    fit: BoxFit.cover,
                  ),
                );
                break;
              case MessageType.MESSAGE_TYPE_VIDEO:
                preview = Container(
                  height: 140,
                  width: 220,
                  decoration: BoxDecoration(
                    color: Colors.black12,
                    borderRadius: BorderRadius.circular(12),
                  ),
                  child: const Center(
                    child: Icon(Icons.videocam, size: 48),
                  ),
                );
                break;
              case MessageType.MESSAGE_TYPE_DOCUMENT:
                preview = Container(
                  height: 140,
                  width: 220,
                  decoration: BoxDecoration(
                    color: Colors.black12,
                    borderRadius: BorderRadius.circular(12),
                  ),
                  child: const Center(
                    child: Icon(Icons.insert_drive_file, size: 48),
                  ),
                );
                break;
              default:
                preview = const SizedBox.shrink();
            }

            return AlertDialog(
              title: const Text('Send media?'),
              content: Column(
                mainAxisSize: MainAxisSize.min,
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  preview,
                  const SizedBox(height: 12),
                  Text(
                    filename,
                    maxLines: 2,
                    overflow: TextOverflow.ellipsis,
                  ),
                ],
              ),
              actions: [
                TextButton(
                  onPressed: () => Navigator.pop(ctx, false),
                  child: const Text('Cancel'),
                ),
                ElevatedButton(
                  onPressed: () => Navigator.pop(ctx, true),
                  child: const Text('Send'),
                ),
              ],
            );
          },
        ) ??
        false;
  }
  
  @override
  Widget build(BuildContext context) {
    // Validate conversation ID
    if (widget.conversationId.isEmpty) {
      return Scaffold(
        appBar: AppBar(
          leading: IconButton(
            icon: const Icon(Icons.arrow_back),
            onPressed: () => Navigator.of(context).maybePop(),
          ),
          title: const Text('Error'),
        ),
        body: Center(
          child: Column(
            mainAxisAlignment: MainAxisAlignment.center,
            children: [
              Icon(Icons.error_outline, size: 64, color: Colors.red[300]),
              const SizedBox(height: 16),
              const Text(
                'Invalid conversation ID',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 8),
              const Text('Please go back and try again.'),
              const SizedBox(height: 16),
              ElevatedButton(
                onPressed: () {
                  Navigator.of(context).maybePop();
                },
                child: const Text('Go Back'),
              ),
            ],
          ),
        ),
      );
    }
    
    final chatState = ref.watch(chatProvider);
    final presence = ref.watch(presenceProvider);

    // Track the other user globally so Chat header can show accurate presence.
    final otherId = widget.otherUserId;
    if (otherId != null && otherId.isNotEmpty) {
      ref.read(presenceProvider.notifier).trackParticipants([
        Participant(
          userId: otherId,
          username: widget.otherUserName ?? otherId,
          avatarUrl: null,
        ),
      ]);
    }
    
    // Listen to message changes and auto-scroll to bottom (must be in build method)
    ref.listen<ChatState>(chatProvider, (previous, next) {
      if (!mounted) return;

      // Immediately mark latest unread message as read when messages arrive
      if (_currentUserId != null && next.messages.isNotEmpty) {
        final unread = next.messages.where((m) =>
            m.senderId != _currentUserId &&
            (!m.readBy.contains(_currentUserId))).toList();
        if (unread.isNotEmpty) {
          final latestUnread = unread.last;
          if (_lastMarkedReadMessageId != latestUnread.id) {
            _lastMarkedReadMessageId = latestUnread.id;
            ref.read(chatProvider.notifier).markMessageAsRead(
              widget.conversationId,
              latestUnread.id,
            );
          }
        }
      }
      
      // Check if new message was added
      if (previous != null && next.messages.length > previous.messages.length) {
        // New message added, scroll to bottom
        Future.delayed(const Duration(milliseconds: 100), () {
          if (!mounted || !_scrollController.hasClients) return;
          _scrollController.animateTo(
            _scrollController.position.maxScrollExtent,
            duration: const Duration(milliseconds: 300),
            curve: Curves.easeOut,
          );
        });
      }
      
      // Track message count for auto-scroll on initial load
      if (!_hasInitialized && next.messages.isNotEmpty && _previousMessageCount == 0) {
        _previousMessageCount = next.messages.length;
        Future.delayed(const Duration(milliseconds: 500), () {
          if (_scrollController.hasClients && mounted) {
            _scrollController.jumpTo(_scrollController.position.maxScrollExtent);
          }
        });
      } else if (next.messages.length != _previousMessageCount) {
        _previousMessageCount = next.messages.length;
      }
    });
    
    if (chatState.error != null && chatState.messages.isEmpty) {
      return Scaffold(
        appBar: AppBar(
          leading: IconButton(
            icon: const Icon(Icons.arrow_back),
            onPressed: () => Navigator.of(context).maybePop(),
          ),
          title: Text(widget.otherUserName ?? 'Chat'),
        ),
        body: Center(
          child: Column(
            mainAxisAlignment: MainAxisAlignment.center,
            children: [
              Icon(Icons.error_outline, size: 64, color: Colors.red[300]),
              const SizedBox(height: 16),
              Text('Error: ${chatState.error}'),
              const SizedBox(height: 16),
              ElevatedButton(
                onPressed: () {
                  if (widget.conversationId.isNotEmpty) {
                    ref.read(chatProvider.notifier).loadMessages(widget.conversationId);
                  }
                },
                child: const Text('Retry'),
              ),
              const SizedBox(height: 8),
              ElevatedButton(
                onPressed: () {
                  Navigator.of(context).popUntil((route) => route.isFirst);
                },
                child: const Text('Go Back'),
              ),
            ],
          ),
        ),
      );
    }
    
    final otherKeyId = widget.otherUserId ?? '';
    final otherKeyName = widget.otherUserName ?? '';
    final isOtherOnline = (otherKeyId.isNotEmpty && presence.isOnlineByUserId[otherKeyId] == true) ||
        (otherKeyName.isNotEmpty && presence.isOnlineByUserId[otherKeyName] == true);

    return Scaffold(
        appBar: AppBar(
          leading: IconButton(
            icon: const Icon(Icons.arrow_back),
            onPressed: () => Navigator.of(context).maybePop(),
          ),
          title: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            mainAxisSize: MainAxisSize.min,
            children: [
              Row(
                children: [
                  Text(
                    widget.otherUserName ?? 'Unknown User',
                    style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold),
                  ),
                  const SizedBox(width: 8),
                  Container(
                    width: 10,
                    height: 10,
                    decoration: BoxDecoration(
                      color: isOtherOnline ? Colors.green : Colors.grey,
                      shape: BoxShape.circle,
                    ),
                  ),
                ],
              ),
              if (widget.otherUserId != null)
                Text(
                  isOtherOnline ? 'Online' : 'Offline',
                  style: const TextStyle(
                    fontSize: 12,
                    color: Colors.white70,
                    fontWeight: FontWeight.normal,
                  ),
                ),
            ],
          ),
          actions: [
            IconButton(icon: const Icon(Icons.videocam), onPressed: () {}),
            IconButton(icon: const Icon(Icons.call), onPressed: () {}),
            IconButton(icon: const Icon(Icons.more_vert), onPressed: () {}),
          ],
        ),
        body: Column(
        children: [
          // Messages List
          Expanded(
            child: chatState.isLoading && chatState.messages.isEmpty
                ? const Center(child: CircularProgressIndicator())
                : chatState.messages.isEmpty
                    ? Center(
                        child: Column(
                          mainAxisAlignment: MainAxisAlignment.center,
                          children: [
                            Icon(Icons.chat_bubble_outline, size: 64, color: Colors.grey[400]),
                            const SizedBox(height: 16),
                            Text(
                              'No messages yet',
                              style: TextStyle(color: Colors.grey[600], fontSize: 16),
                            ),
                            const SizedBox(height: 8),
                            Text(
                              'Start the conversation!',
                              style: TextStyle(color: Colors.grey[500], fontSize: 14),
                            ),
                          ],
                        ),
                      )
                    : ListView.builder(
                        controller: _scrollController,
                        reverse: false, // Latest messages at bottom (oldest first, newest last)
                        itemCount: chatState.messages.length,
                        itemBuilder: (context, index) {
                          final message = chatState.messages[index];
                          return GestureDetector(
                            onLongPress: () {
                              _showMessageOptions(context, message);
                            },
                            child: MessageBubble(
                              message: message,
                              currentUserId: _currentUserId,
                            ),
                          );
                        },
                      ),
          ),
          
          // Typing indicator
          if (chatState.isTyping && chatState.typingUserId != _currentUserId)
            Padding(
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
              child: Row(
                children: [
                  Text(
                    '${widget.otherUserName ?? 'User'} is typing...',
                    style: TextStyle(
                      color: Colors.grey[600],
                      fontSize: 12,
                      fontStyle: FontStyle.italic,
                    ),
                  ),
                  const SizedBox(width: 8),
                  TypingIndicator(isTyping: true),
                ],
              ),
            ),
          
          // Input
          Container(
            padding: const EdgeInsets.all(8.0),
            child: Row(
              children: [
                IconButton(
                  icon: const Icon(Icons.attach_file),
                  onPressed: _showMediaPicker,
                  tooltip: 'Attach file',
                ),
                GestureDetector(
                  onLongPressStart: (_) => _startVoiceRecording(),
                  onLongPressEnd: (_) => _stopVoiceRecording(send: true),
                  onLongPressCancel: () => _stopVoiceRecording(send: false),
                  child: Padding(
                    padding: const EdgeInsets.only(right: 6),
                    child: CircleAvatar(
                      radius: 18,
                      backgroundColor: _isRecording ? Colors.red : Colors.grey[300],
                      child: Icon(
                        Icons.mic,
                        color: _isRecording ? Colors.white : Colors.black87,
                        size: 20,
                      ),
                    ),
                  ),
                ),
                Expanded(
                  child: TextField(
                    controller: _messageController,
                    enabled: !_isRecording,
                    decoration: InputDecoration(
                      hintText: _isRecording ? 'Recording... ${_recordSeconds}s (release to send)' : 'Type a message',
                      border: OutlineInputBorder(
                        borderRadius: BorderRadius.circular(25),
                      ),
                      contentPadding: const EdgeInsets.symmetric(
                        horizontal: 20,
                        vertical: 10,
                      ),
                    ),
                    onChanged: (text) {
                      if (!_isRecording) {
                        _handleTyping(text.isNotEmpty);
                      }
                    },
                    onSubmitted: (text) => _sendMessage(),
                  ),
                ),
                const SizedBox(width: 8),
                FloatingActionButton(
                  onPressed: _sendMessage,
                  mini: true,
                  child: const Icon(Icons.send),
                ),
              ],
            ),
          ),
        ],
        ),
    );
  }

  Future<void> _startVoiceRecording() async {
    if (!mounted) return;
    if (_isRecording) return;

    final ok = await _recorder.hasPermission();
    if (!ok) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Microphone permission denied')),
      );
      return;
    }

    final dir = await getTemporaryDirectory();
    final filename = 'voice_${DateTime.now().millisecondsSinceEpoch}.m4a';
    final path = p.join(dir.path, filename);

    try {
      await _recorder.start(
        const RecordConfig(
          encoder: AudioEncoder.aacLc,
          bitRate: 128000,
          sampleRate: 44100,
        ),
        path: path,
      );

      if (!mounted) return;
      setState(() {
        _isRecording = true;
        _recordSeconds = 0;
      });

      _recordTimer?.cancel();
      _recordTimer = Timer.periodic(const Duration(seconds: 1), (_) {
        if (!mounted) return;
        setState(() => _recordSeconds += 1);
      });
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Failed to start recording: $e')),
      );
    }
  }

  Future<void> _stopVoiceRecording({required bool send}) async {
    if (!_isRecording) return;
    _recordTimer?.cancel();
    _recordTimer = null;

    String? path;
    try {
      path = await _recorder.stop();
    } catch (_) {}

    if (!mounted) return;
    setState(() => _isRecording = false);

    if (!send) return;
    if (path == null || path.isEmpty) return;

    final file = File(path);
    if (!await file.exists()) return;
    final bytes = await file.length();
    if (bytes < 1200) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Recording too short')),
      );
      return;
    }

    await _uploadAndSendMedia(
      file,
      p.basename(path),
      'audio/mp4',
      MessageType.MESSAGE_TYPE_DOCUMENT,
    );
  }
  
  void _sendMessage() async {
    if (_messageController.text.trim().isEmpty || !mounted) return;
    
    final content = _messageController.text.trim();
    _messageController.clear();
    
    // Stop typing indicator
    _handleTyping(false);
    
    try {
      final sent = await ref.read(chatProvider.notifier).sendMessage(
        widget.conversationId,
        content,
      );

      if (!mounted) return;
      if (sent == null) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Failed to send message')),
        );
        return;
      }
      
      // Scroll to bottom after sending
      if (_scrollController.hasClients && mounted) {
        _scrollController.animateTo(
          _scrollController.position.maxScrollExtent,
          duration: const Duration(milliseconds: 300),
          curve: Curves.easeOut,
        );
      }
      
      // Refresh messages after sending to get latest from server
      await Future.delayed(const Duration(milliseconds: 500));
      if (mounted) {
        ref.read(chatProvider.notifier).refreshMessages(widget.conversationId);
      }
    } catch (e) {
      if (!mounted) return;
      final messenger = ScaffoldMessenger.maybeOf(context);
      if (messenger != null && mounted) {
        messenger.showSnackBar(
          SnackBar(content: Text('Failed to send message: $e')),
        );
      }
    }
  }

  void _showMessageOptions(BuildContext context, Message message) {
    if (!mounted) return;
    final isMe = message.senderId == _currentUserId;
    
    showModalBottomSheet(
      context: context,
      builder: (sheetContext) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            if (isMe)
              ListTile(
                leading: const Icon(Icons.delete, color: Colors.red),
                title: const Text('Delete Message'),
                onTap: () {
                  Navigator.pop(sheetContext);
                  if (mounted) {
                    _deleteMessage(message);
                  }
                },
              ),
            ListTile(
              leading: const Icon(Icons.copy),
              title: const Text('Copy'),
              onTap: () {
                Navigator.pop(sheetContext);
                if (mounted && sheetContext.mounted) {
                  ScaffoldMessenger.of(sheetContext).showSnackBar(
                    const SnackBar(content: Text('Message copied')),
                  );
                }
              },
            ),
          ],
        ),
      ),
    );
  }

  void _deleteMessage(Message message) async {
    if (!mounted) return;
    
    try {
      await ref.read(chatProvider.notifier).deleteMessage(message.id);
      if (!mounted) return;
      // Use a BuildContext that's guaranteed to be valid
      final messenger = ScaffoldMessenger.maybeOf(context);
      if (messenger != null && mounted) {
        messenger.showSnackBar(
          const SnackBar(content: Text('Message deleted')),
        );
      }
    } catch (e) {
      if (!mounted) return;
      final messenger = ScaffoldMessenger.maybeOf(context);
      if (messenger != null && mounted) {
        messenger.showSnackBar(
          SnackBar(content: Text('Failed to delete message: $e')),
        );
      }
    }
  }

  Timer? _typingTimer;
  Timer? _onlineStatusTimer;
  
  void _handleTyping(bool isTyping) {
    _typingTimer?.cancel();
    
    if (isTyping) {
      // Send typing indicator (realtime)
      ref.read(chatProvider.notifier).setTyping(true, _currentUserId);
      ref.read(chatProvider.notifier).sendTyping(widget.conversationId, true);
      
      // Auto-stop typing after 3 seconds of no typing
      _typingTimer = Timer(const Duration(seconds: 3), () {
        _handleTyping(false);
      });
    } else {
      // Stop typing indicator
      ref.read(chatProvider.notifier).setTyping(false, null);
      ref.read(chatProvider.notifier).sendTyping(widget.conversationId, false);
    }
  }

  void _pollOnlineStatus() {
    _onlineStatusTimer?.cancel();
    
    if (widget.otherUserId == null || !mounted) return;
    
    // Update online status immediately
    ref.read(chatProvider.notifier).updateOtherUserOnlineStatus(widget.otherUserId!);
    
    // Poll every 5 seconds
    _onlineStatusTimer = Timer.periodic(const Duration(seconds: 5), (timer) {
      if (!mounted || widget.otherUserId == null) {
        timer.cancel();
        return;
      }
      ref.read(chatProvider.notifier).updateOtherUserOnlineStatus(widget.otherUserId!);
    });
  }

  void _showMediaPicker() {
    showModalBottomSheet(
      context: context,
      builder: (context) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            ListTile(
              leading: const Icon(Icons.photo_library),
              title: const Text('Photo Library'),
              onTap: () {
                Navigator.pop(context);
                _pickImage(ImageSource.gallery);
              },
            ),
            ListTile(
              leading: const Icon(Icons.camera_alt),
              title: const Text('Camera'),
              onTap: () {
                Navigator.pop(context);
                _pickImage(ImageSource.camera);
              },
            ),
            ListTile(
              leading: const Icon(Icons.video_library),
              title: const Text('Video Library'),
              onTap: () {
                Navigator.pop(context);
                _pickVideo(ImageSource.gallery);
              },
            ),
            ListTile(
              leading: const Icon(Icons.insert_drive_file),
              title: const Text('Document'),
              onTap: () {
                Navigator.pop(context);
                _pickDocument();
              },
            ),
            ListTile(
              leading: const Icon(Icons.location_on),
              title: const Text('Location'),
              onTap: () {
                Navigator.pop(context);
                _pickLocation();
              },
            ),
          ],
        ),
      ),
    );
  }

  Future<void> _pickLocation() async {
    if (!mounted) return;

    final choice = await showModalBottomSheet<String>(
      context: context,
      builder: (ctx) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            ListTile(
              leading: const Icon(Icons.my_location),
              title: const Text('Send current location'),
              onTap: () => Navigator.pop(ctx, 'current'),
            ),
            ListTile(
              leading: const Icon(Icons.location_searching),
              title: const Text('Share live location (15 min)'),
              subtitle: const Text('Updates while the app is open'),
              onTap: () => Navigator.pop(ctx, 'live'),
            ),
          ],
        ),
      ),
    );

    if (choice == null) return;

    if (choice == 'current') {
      await _sendCurrentLocation();
    } else if (choice == 'live') {
      await _startLiveLocationShare(const Duration(minutes: 15));
    }
  }

  Future<Position?> _getCurrentPositionWithPermission() async {
    // Ensure location services are enabled
    final serviceEnabled = await Geolocator.isLocationServiceEnabled();
    if (!serviceEnabled) {
      if (!mounted) return null;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Location services are disabled')),
      );
      return null;
    }

    var permission = await Geolocator.checkPermission();
    if (permission == LocationPermission.denied) {
      permission = await Geolocator.requestPermission();
    }

    if (permission == LocationPermission.denied) {
      if (!mounted) return null;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Location permission denied')),
      );
      return null;
    }

    if (permission == LocationPermission.deniedForever) {
      if (!mounted) return null;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Location permission permanently denied. Enable it in Settings.')),
      );
      return null;
    }

    try {
      return await Geolocator.getCurrentPosition(
        locationSettings: const LocationSettings(accuracy: LocationAccuracy.high),
      ).timeout(const Duration(seconds: 15));
    } catch (e) {
      if (!mounted) return null;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Failed to get location: $e')),
      );
      return null;
    }
  }

  String _buildGeoUri({
    required double lat,
    required double lng,
    required bool live,
    String? sessionId,
    int? expiresAtMillis,
  }) {
    final qp = <String, String>{};
    if (live) qp['live'] = '1';
    if (sessionId != null && sessionId.isNotEmpty) qp['sid'] = sessionId;
    if (expiresAtMillis != null) qp['exp'] = '$expiresAtMillis';
    return Uri(
      scheme: 'geo',
      path: '${lat.toStringAsFixed(6)},${lng.toStringAsFixed(6)}',
      queryParameters: qp.isEmpty ? null : qp,
    ).toString();
  }

  Future<void> _sendCurrentLocation() async {
    if (!mounted) return;

    final pos = await _getCurrentPositionWithPermission();
    if (pos == null || !mounted) return;

    final geo = _buildGeoUri(lat: pos.latitude, lng: pos.longitude, live: false);

    final sent = await ref.read(chatProvider.notifier).sendMessage(
      widget.conversationId,
      '📍 Location',
      mediaUrl: geo,
      messageType: MessageType.MESSAGE_TYPE_LOCATION,
    );

    if (!mounted) return;
    if (sent == null) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Failed to send location')),
      );
    }
  }

  Future<void> _startLiveLocationShare(Duration duration) async {
    if (!mounted) return;

    // Stop any existing live share from this screen.
    await _liveLocationSub?.cancel();
    _liveLocationStopTimer?.cancel();
    _liveLocationSub = null;
    _liveLocationStopTimer = null;

    final pos = await _getCurrentPositionWithPermission();
    if (pos == null || !mounted) return;

    final sid = const Uuid().v4();
    final expiresAt = DateTime.now().add(duration).millisecondsSinceEpoch;

    // Send initial live location message.
    final geo = _buildGeoUri(lat: pos.latitude, lng: pos.longitude, live: true, sessionId: sid, expiresAtMillis: expiresAt);
    final initial = await ref.read(chatProvider.notifier).sendMessage(
      widget.conversationId,
      '📍 Live location',
      mediaUrl: geo,
      messageType: MessageType.MESSAGE_TYPE_LOCATION,
    );

    if (!mounted) return;
    if (initial == null) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Failed to start live location')),
      );
      return;
    }

    // Stream updates while the app is open.
    final settings = const LocationSettings(
      accuracy: LocationAccuracy.high,
      distanceFilter: 10,
    );

    _liveLocationSub = Geolocator.getPositionStream(locationSettings: settings).listen(
      (p) async {
        if (!mounted) return;
        final now = DateTime.now().millisecondsSinceEpoch;
        if (now >= expiresAt) return;

        final updateGeo = _buildGeoUri(
          lat: p.latitude,
          lng: p.longitude,
          live: true,
          sessionId: sid,
          expiresAtMillis: expiresAt,
        );

        // Send update. The provider collapses live updates by session id into one bubble.
        await ref.read(chatProvider.notifier).sendMessage(
          widget.conversationId,
          '📍 Live location',
          mediaUrl: updateGeo,
          messageType: MessageType.MESSAGE_TYPE_LOCATION,
        );
      },
      onError: (_) {},
    );

    _liveLocationStopTimer = Timer(duration, () async {
      await _liveLocationSub?.cancel();
      _liveLocationSub = null;
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Live location ended')),
        );
      }
    });

    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(
        content: const Text('Sharing live location'),
        action: SnackBarAction(
          label: 'Stop',
          onPressed: () async {
            await _liveLocationSub?.cancel();
            _liveLocationSub = null;
            _liveLocationStopTimer?.cancel();
            _liveLocationStopTimer = null;
            if (mounted) {
              ScaffoldMessenger.of(context).showSnackBar(
                const SnackBar(content: Text('Live location stopped')),
              );
            }
          },
        ),
      ),
    );
  }

  Future<void> _pickImage(ImageSource source) async {
    try {
      final ImagePicker picker = ImagePicker();
      final XFile? image = await picker.pickImage(source: source, imageQuality: 85);
      
      if (image != null && mounted) {
        final file = File(image.path);
        final ok = await _confirmSendMedia(
          file: file,
          filename: image.name,
          messageType: MessageType.MESSAGE_TYPE_IMAGE,
        );
        if (!ok) return;
        await _uploadAndSendMedia(
          file,
          image.name,
          'image/${image.path.split('.').last}',
          MessageType.MESSAGE_TYPE_IMAGE,
        );
      }
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Failed to pick image: $e')),
      );
    }
  }

  Future<void> _pickVideo(ImageSource source) async {
    try {
      final ImagePicker picker = ImagePicker();
      final XFile? video = await picker.pickVideo(source: source);
      
      if (video != null && mounted) {
        final file = File(video.path);
        final ext = video.path.split('.').last.toLowerCase();
        final contentType = switch (ext) {
          'mp4' => 'video/mp4',
          'mov' => 'video/quicktime',
          '3gp' => 'video/3gpp',
          'mkv' => 'video/x-matroska',
          _ => 'video/mp4',
        };
        final ok = await _confirmSendMedia(
          file: file,
          filename: video.name,
          messageType: MessageType.MESSAGE_TYPE_VIDEO,
        );
        if (!ok) return;
        await _uploadAndSendMedia(
          file,
          video.name,
          contentType,
          MessageType.MESSAGE_TYPE_VIDEO,
        );
      }
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Failed to pick video: $e')),
      );
    }
  }

  Future<void> _pickDocument() async {
    try {
      final FilePickerResult? result = await FilePicker.platform.pickFiles(
        type: FileType.any,
      );

      if (result != null && result.files.single.path != null && mounted) {
        final file = File(result.files.single.path!);
        final fileName = result.files.single.name;
        final mimeType = result.files.single.extension != null
            ? _getMimeTypeFromExtension(result.files.single.extension!)
            : 'application/octet-stream';

        final ok = await _confirmSendMedia(
          file: file,
          filename: fileName,
          messageType: MessageType.MESSAGE_TYPE_DOCUMENT,
        );
        if (!ok) return;

        await _uploadAndSendMedia(
          file,
          fileName,
          mimeType,
          MessageType.MESSAGE_TYPE_DOCUMENT,
        );
      }
    } catch (e) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Failed to pick document: $e')),
      );
    }
  }

  String _getMimeTypeFromExtension(String extension) {
    switch (extension.toLowerCase()) {
      case 'pdf':
        return 'application/pdf';
      case 'doc':
      case 'docx':
        return 'application/msword';
      case 'xls':
      case 'xlsx':
        return 'application/vnd.ms-excel';
      case 'txt':
        return 'text/plain';
      default:
        return 'application/octet-stream';
    }
  }

  Future<void> _uploadAndSendMedia(
    File file,
    String filename,
    String contentType,
    MessageType messageType,
  ) async {
    if (!mounted) return;

    // Show loading dialog with progress
    bool dialogOpen = true;
    showDialog(
      context: context,
      barrierDismissible: false,
      builder: (dialogContext) => PopScope(
        canPop: false,
        child: Center(
          child: Container(
            padding: const EdgeInsets.all(24),
            decoration: BoxDecoration(
              color: Theme.of(context).cardColor,
              borderRadius: BorderRadius.circular(12),
            ),
            child: Column(
              mainAxisSize: MainAxisSize.min,
              children: [
                const CircularProgressIndicator(),
                const SizedBox(height: 16),
                Text(
                  'Uploading ${messageType == MessageType.MESSAGE_TYPE_IMAGE ? 'photo' : messageType == MessageType.MESSAGE_TYPE_VIDEO ? 'video' : 'file'}...',
                  style: const TextStyle(fontSize: 16),
                ),
              ],
            ),
          ),
        ),
      ),
    );

    void closeDialog() {
      if (dialogOpen && mounted) {
        dialogOpen = false;
        Navigator.of(context, rootNavigator: true).pop();
      }
    }

    try {
      final fileBytes = await file.readAsBytes();
      final fileSize = fileBytes.length;

      print('📤 Starting direct media upload: $filename ($fileSize bytes, $contentType)');

      // Use direct upload endpoint (bypasses presigned URL signature issues)
      final uploadUrl = Uri.parse('${AppConfig.apiBaseUrl}/api/media/upload');
      
      final uploadResponse = await http.post(
        uploadUrl,
        headers: {
          'Content-Type': contentType,
          'X-Filename': filename,
          'X-Content-Type': contentType,
        },
        body: fileBytes,
      ).timeout(const Duration(minutes: 5));

      print('📤 Upload response status: ${uploadResponse.statusCode}');
      print('📤 Upload response body: ${uploadResponse.body}');
      
      if (uploadResponse.statusCode < 200 || uploadResponse.statusCode >= 300) {
        final errorBody = uploadResponse.body.length > 200 
            ? uploadResponse.body.substring(0, 200) 
            : uploadResponse.body;
        throw Exception('Upload failed: ${uploadResponse.statusCode} - $errorBody');
      }

      // Parse response
      final responseData = json.decode(uploadResponse.body);
      String mediaUrl = responseData['mediaUrl']?.toString() ?? '';
      String? thumbnailUrl = responseData['thumbnailUrl']?.toString();
      
      if (mediaUrl.isEmpty) {
        throw Exception('Invalid response: missing mediaUrl');
      }

      print('✅ Upload complete: mediaUrl=$mediaUrl');

      // Send message with media
      print('📤 Sending message...');
      final content = contentType.toLowerCase().startsWith('audio/')
          ? '🎤 Voice note'
          : messageType == MessageType.MESSAGE_TYPE_IMAGE
          ? '📷 Photo'
          : messageType == MessageType.MESSAGE_TYPE_VIDEO
              ? '🎥 Video'
              // Include the original filename so the receiver can see what was sent.
              : '📄 $filename';

      // Close loading indicator before sending message
      closeDialog();

      final sent = await ref.read(chatProvider.notifier).sendMessage(
        widget.conversationId,
        content,
        mediaUrl: mediaUrl,
        mediaThumbnailUrl: thumbnailUrl,
        messageType: messageType,
      );

      if (!mounted) return;
      if (sent == null) {
        throw Exception('Failed to send message');
      }

      print('✅ Message sent!');

      // Scroll to bottom after sending
      if (_scrollController.hasClients && mounted) {
        _scrollController.animateTo(
          _scrollController.position.maxScrollExtent,
          duration: const Duration(milliseconds: 300),
          curve: Curves.easeOut,
        );
      }

      // Refresh messages after sending
      await Future.delayed(const Duration(milliseconds: 500));
      if (mounted) {
        ref.read(chatProvider.notifier).refreshMessages(widget.conversationId);
      }
      
      // Show success feedback
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(
            content: Text('${messageType == MessageType.MESSAGE_TYPE_IMAGE ? 'Photo' : messageType == MessageType.MESSAGE_TYPE_VIDEO ? 'Video' : 'File'} sent successfully'),
            backgroundColor: Colors.green,
            duration: const Duration(seconds: 2),
          ),
        );
      }
    } catch (e) {
      print('❌ Media upload failed: $e');
      
      closeDialog();

      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(
            content: Text('Failed to upload: ${e.toString().replaceAll('Exception: ', '')}'),
            backgroundColor: Colors.red,
            duration: const Duration(seconds: 4),
          ),
        );
      }
    }
  }
  
  String _fixUrlForEmulator(String url) {
    if (url.contains('localhost') || url.contains('127.0.0.1')) {
      return url.replaceAll('localhost', '10.0.2.2').replaceAll('127.0.0.1', '10.0.2.2');
    }
    return url;
  }
}

class MessageBubble extends StatelessWidget {
  final Message message;
  final String? currentUserId;
  
  const MessageBubble({
    Key? key,
    required this.message,
    this.currentUserId,
  }) : super(key: key);
  
  @override
  Widget build(BuildContext context) {
    // Compare senderId with currentUserId to determine if message is from current user
    // Handle null/empty cases and normalize comparison
    final normalizedSenderId = message.senderId.trim().toLowerCase();
    final normalizedCurrentUserId = (currentUserId ?? '').trim().toLowerCase();
    
    // Debug logging to troubleshoot ID mismatch
    if (currentUserId != null) {
      print('🔍 MessageBubble: senderId="$normalizedSenderId", currentUserId="$normalizedCurrentUserId", match=${normalizedSenderId == normalizedCurrentUserId}');
    }
    
    final isMe = currentUserId != null && 
                 currentUserId!.isNotEmpty && 
                 normalizedSenderId == normalizedCurrentUserId;
    
    // More distinct colors for sender vs receiver
    final senderColor = const Color(0xFF007AFF); // iOS blue for sender
    final receiverColor = Colors.grey[200]!; // Light grey for receiver
    
    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 4, horizontal: 12),
      child: Row(
        mainAxisAlignment: isMe ? MainAxisAlignment.end : MainAxisAlignment.start,
        crossAxisAlignment: CrossAxisAlignment.end,
        children: [
          if (!isMe) ...[
            // Avatar for received messages (left side)
            CircleAvatar(
              radius: 18,
              backgroundColor: Colors.grey[400],
              child: Icon(Icons.person, size: 18, color: Colors.white),
            ),
            const SizedBox(width: 10),
          ],
          Flexible(
            child: Container(
              constraints: BoxConstraints(
                maxWidth: MediaQuery.of(context).size.width * 0.75,
              ),
              padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 10),
              decoration: BoxDecoration(
                color: isMe ? senderColor : receiverColor,
                borderRadius: BorderRadius.only(
                  topLeft: const Radius.circular(18),
                  topRight: const Radius.circular(18),
                  bottomLeft: Radius.circular(isMe ? 18 : 4),
                  bottomRight: Radius.circular(isMe ? 4 : 18),
                ),
                boxShadow: [
                  BoxShadow(
                    color: Colors.black.withOpacity(0.05),
                    blurRadius: 4,
                    offset: const Offset(0, 2),
                  ),
                ],
              ),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                mainAxisSize: MainAxisSize.min,
                children: [
                  // Media content (image, video, document)
                  if (message.mediaUrl != null) ...[
                    _buildMediaContent(context, message, isMe),
                    if (message.content.isNotEmpty) const SizedBox(height: 8),
                  ],
                  // Text content
                  if (message.content.isNotEmpty)
                    Text(
                      message.content,
                      style: TextStyle(
                        color: isMe ? Colors.white : Colors.black87,
                        fontSize: 16,
                        height: 1.3,
                      ),
                    ),
                  const SizedBox(height: 4),
                  Row(
                    mainAxisSize: MainAxisSize.min,
                    children: [
                      Text(
                        _formatTime(message.createdAt),
                        style: TextStyle(
                          fontSize: 11,
                          color: isMe ? Colors.white70 : Colors.grey[600],
                        ),
                      ),
                      // Read receipt indicators (only for sent messages)
                      if (isMe) ...[
                        const SizedBox(width: 4),
                        if (message.readBy.isNotEmpty)
                          Icon(Icons.done_all, size: 14, color: Colors.white.withOpacity(0.9))
                        else
                          Icon(Icons.done, size: 14, color: Colors.white70),
                      ],
                    ],
                  ),
                ],
              ),
            ),
          ),
          if (isMe) ...[
            const SizedBox(width: 10),
            // Avatar for sent messages (right side)
            CircleAvatar(
              radius: 18,
              backgroundColor: senderColor,
              child: const Icon(Icons.person, size: 18, color: Colors.white),
            ),
          ],
        ],
      ),
    );
  }

  Future<void> _downloadAndOpenFile(BuildContext context, String url, {String? title}) async {
    final uri = Uri.tryParse(url);
    if (uri == null) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Invalid document URL')),
      );
      return;
    }

    String safeName(String? name) {
      var n = (name ?? '').trim();
      if (n.isEmpty) n = 'document';
      n = n.replaceAll(RegExp(r'[\\/:*?"<>|]'), '_');
      if (n.length > 80) n = n.substring(0, 80);
      return n;
    }

    String fileExtFrom(String? nameOrUrl) {
      final s = (nameOrUrl ?? '').toLowerCase();
      final dot = s.lastIndexOf('.');
      if (dot == -1 || dot == s.length - 1) return '';
      final ext = s.substring(dot);
      // keep only reasonable extensions
      if (ext.length > 8) return '';
      return ext;
    }

    final suggestedExt = fileExtFrom(title) != '' ? fileExtFrom(title) : fileExtFrom(uri.path);
    final filename = safeName(title) + (suggestedExt.isNotEmpty ? suggestedExt : '');

    // Blocking progress dialog while downloading (simple + reliable UX).
    showDialog(
      context: context,
      barrierDismissible: false,
      builder: (_) => const Center(child: CircularProgressIndicator()),
    );

    try {
      final res = await http.get(uri).timeout(const Duration(minutes: 2));
      if (res.statusCode < 200 || res.statusCode >= 300) {
        throw Exception('Download failed (${res.statusCode})');
      }
      if (res.bodyBytes.isEmpty) {
        throw Exception('Downloaded file is empty');
      }

      Directory dir;
      if (Platform.isAndroid) {
        final extDir = await getExternalStorageDirectory();
        dir = extDir ?? await getApplicationDocumentsDirectory();
      } else {
        dir = await getApplicationDocumentsDirectory();
      }
      final file = File('${dir.path}/$filename');
      await file.writeAsBytes(res.bodyBytes, flush: true);

      if (context.mounted) {
        final messenger = ScaffoldMessenger.maybeOf(context);
        final result = await OpenFilex.open(file.path);
        if (result.type != ResultType.done && messenger != null) {
          messenger.showSnackBar(
            SnackBar(content: Text(result.message.isNotEmpty ? result.message : 'Could not open file')),
          );
        }
      }
    } catch (e) {
      if (context.mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(content: Text(e.toString().replaceAll('Exception: ', ''))),
        );
      }
    } finally {
      if (context.mounted) {
        Navigator.of(context, rootNavigator: true).pop();
      }
    }
  }

  Widget _buildMediaContent(BuildContext context, Message message, bool isMe) {
    final thumbnailUrl = message.mediaThumbnailUrl ?? message.mediaUrl;
    bool isLikelyImageUrl(String? url) {
      if (url == null) return false;
      final lower = url.toLowerCase();
      return lower.endsWith('.jpg') ||
          lower.endsWith('.jpeg') ||
          lower.endsWith('.png') ||
          lower.endsWith('.gif') ||
          lower.endsWith('.webp');
    }

    bool isLikelyVideoUrl(String? url) {
      if (url == null) return false;
      final lower = url.toLowerCase();
      return lower.endsWith('.mp4') ||
          lower.endsWith('.mov') ||
          lower.endsWith('.mkv') ||
          lower.endsWith('.3gp') ||
          lower.endsWith('.webm');
    }

    bool isLikelyAudioUrl(String? url) {
      if (url == null) return false;
      final lower = url.toLowerCase();
      return lower.endsWith('.m4a') ||
          lower.endsWith('.aac') ||
          lower.endsWith('.mp3') ||
          lower.endsWith('.wav') ||
          lower.endsWith('.ogg') ||
          lower.endsWith('.opus');
    }

    bool isLikelyPdfUrl(String? url) {
      if (url == null) return false;
      return url.toLowerCase().endsWith('.pdf');
    }

    bool isGeoUrl(String? url) {
      if (url == null) return false;
      return url.toLowerCase().startsWith('geo:');
    }

    ({double lat, double lng, bool live, String? sid, int? exp})? parseGeo(String? url) {
      if (url == null) return null;
      final uri = Uri.tryParse(url);
      if (uri == null) return null;
      if (uri.scheme != 'geo') return null;
      final parts = uri.path.split(',');
      if (parts.length != 2) return null;
      final lat = double.tryParse(parts[0]);
      final lng = double.tryParse(parts[1]);
      if (lat == null || lng == null) return null;
      final live = uri.queryParameters['live'] == '1';
      final sid = uri.queryParameters['sid'];
      final exp = int.tryParse(uri.queryParameters['exp'] ?? '');
      return (lat: lat, lng: lng, live: live, sid: sid, exp: exp);
    }

    Future<void> openInOpenStreetMap(BuildContext context, double lat, double lng) async {
      final uri = Uri.parse('https://www.openstreetmap.org/?mlat=$lat&mlon=$lng#map=18/$lat/$lng');
      var ok = await launchUrl(uri, mode: LaunchMode.externalApplication);
      ok = ok || await launchUrl(uri, mode: LaunchMode.platformDefault);
      ok = ok || await launchUrl(uri, mode: LaunchMode.inAppBrowserView);
      if (!ok && context.mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Could not open location')),
        );
      }
    }

    String displayDocumentName(Message m) {
      final content = m.content.trim();
      // If we sent "📄 filename.pdf", show that name.
      if (content.startsWith('📄')) {
        final cleaned = content.replaceFirst('📄', '').trim();
        if (cleaned.isNotEmpty) return cleaned;
      }
      final rawUrl = m.mediaUrl;
      if (rawUrl == null) return 'Document';
      final uri = Uri.tryParse(rawUrl);
      if (uri == null) return 'Document';
      final seg = uri.pathSegments.isNotEmpty ? uri.pathSegments.last : '';
      if (seg.isEmpty) return 'Document';
      return Uri.decodeComponent(seg);
    }

    // If messageType parsing fails upstream (e.g. enum arrives as number/string mismatch),
    // still render something sensible based on the media URL.
    final effectiveType = (message.messageType == MessageType.MESSAGE_TYPE_IMAGE ||
            message.messageType == MessageType.MESSAGE_TYPE_VIDEO ||
            message.messageType == MessageType.MESSAGE_TYPE_DOCUMENT ||
            message.messageType == MessageType.MESSAGE_TYPE_LOCATION)
        ? message.messageType
        : (isGeoUrl(message.mediaUrl)
            ? MessageType.MESSAGE_TYPE_LOCATION
            : isLikelyImageUrl(message.mediaUrl)
            ? MessageType.MESSAGE_TYPE_IMAGE
            : isLikelyVideoUrl(message.mediaUrl)
                ? MessageType.MESSAGE_TYPE_VIDEO
                : MessageType.MESSAGE_TYPE_DOCUMENT);
    
    switch (effectiveType) {
      case MessageType.MESSAGE_TYPE_IMAGE:
        final heroTag = 'img_${message.id}';
        return GestureDetector(
          onTap: () {
            Navigator.of(context).push(
              MaterialPageRoute(
                builder: (_) => ImagePreviewScreen(
                  imageUrl: message.mediaUrl!,
                  heroTag: heroTag,
                ),
              ),
            );
          },
          child: ClipRRect(
            borderRadius: BorderRadius.circular(12),
            child: Hero(
              tag: heroTag,
              child: CachedNetworkImage(
                imageUrl: message.mediaUrl!,
                placeholder: (context, url) => Container(
                  width: 200,
                  height: 200,
                  color: Colors.grey[300],
                  child: const Center(child: CircularProgressIndicator()),
                ),
                errorWidget: (context, url, error) => Container(
                  width: 200,
                  height: 200,
                  color: Colors.grey[300],
                  child: const Icon(Icons.broken_image, size: 48),
                ),
                fit: BoxFit.cover,
                width: 200,
                height: 200,
              ),
            ),
          ),
        );
      case MessageType.MESSAGE_TYPE_VIDEO:
        return GestureDetector(
          onTap: message.mediaUrl == null
              ? null
              : () {
                  Navigator.of(context).push(
                    MaterialPageRoute(
                      builder: (_) => VideoPreviewScreen(videoUrl: message.mediaUrl!),
                    ),
                  );
                },
          child: Stack(
            children: [
              ClipRRect(
                borderRadius: BorderRadius.circular(12),
                child: isLikelyImageUrl(thumbnailUrl)
                    ? CachedNetworkImage(
                        imageUrl: thumbnailUrl!,
                        placeholder: (context, url) => Container(
                          width: 200,
                          height: 200,
                          color: Colors.grey[300],
                          child: const Center(child: CircularProgressIndicator()),
                        ),
                        errorWidget: (context, url, error) => Container(
                          width: 200,
                          height: 200,
                          color: Colors.grey[300],
                          child: const Icon(Icons.videocam, size: 48),
                        ),
                        fit: BoxFit.cover,
                        width: 200,
                        height: 200,
                      )
                    : Container(
                        width: 200,
                        height: 200,
                        color: Colors.grey[300],
                        child: const Icon(Icons.videocam, size: 48),
                      ),
              ),
              Positioned.fill(
                child: Center(
                  child: Container(
                    padding: const EdgeInsets.all(12),
                    decoration: BoxDecoration(
                      color: Colors.black.withOpacity(0.5),
                      shape: BoxShape.circle,
                    ),
                    child: const Icon(Icons.play_arrow, color: Colors.white, size: 32),
                  ),
                ),
              ),
            ],
          ),
        );
      case MessageType.MESSAGE_TYPE_DOCUMENT:
        if (isLikelyAudioUrl(message.mediaUrl) || message.content.trim().startsWith('🎤')) {
          final url = message.mediaUrl;
          if (url == null) return const SizedBox.shrink();
          return VoiceNotePlayer(url: url, isMe: isMe);
        }
        final docName = displayDocumentName(message);
        final isPdf = isLikelyPdfUrl(message.mediaUrl) || docName.toLowerCase().endsWith('.pdf');
        return InkWell(
          onTap: message.mediaUrl == null
              ? null
              : () => _downloadAndOpenFile(context, message.mediaUrl!, title: docName),
          borderRadius: BorderRadius.circular(8),
          child: Container(
            padding: const EdgeInsets.all(12),
            decoration: BoxDecoration(
              color: isMe ? Colors.white.withOpacity(0.2) : Colors.grey[300],
              borderRadius: BorderRadius.circular(8),
            ),
            child: Row(
              mainAxisSize: MainAxisSize.min,
              children: [
                Icon(
                  isPdf ? Icons.picture_as_pdf : Icons.insert_drive_file,
                  color: isMe ? Colors.white : Colors.grey[700],
                  size: 32,
                ),
                const SizedBox(width: 12),
                Flexible(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        isPdf ? 'PDF' : 'Document',
                        style: TextStyle(
                          color: isMe ? Colors.white : Colors.black87,
                          fontWeight: FontWeight.bold,
                        ),
                      ),
                      Text(
                        docName,
                        maxLines: 1,
                        overflow: TextOverflow.ellipsis,
                        style: TextStyle(
                          color: isMe ? Colors.white : Colors.black87,
                        ),
                      ),
                      if (message.mediaUrl != null)
                        Text(
                          'Tap to open',
                          style: TextStyle(
                            color: isMe ? Colors.white70 : Colors.grey[600],
                            fontSize: 12,
                          ),
                        ),
                    ],
                  ),
                ),
              ],
            ),
          ),
        );
      case MessageType.MESSAGE_TYPE_LOCATION:
        final geo = parseGeo(message.mediaUrl);
        if (geo == null) return const SizedBox.shrink();
        final live = geo.live;
        final expiresAt = geo.exp != null ? DateTime.fromMillisecondsSinceEpoch(geo.exp!) : null;
        final isExpired = expiresAt != null && DateTime.now().isAfter(expiresAt);
        final center = LatLng(geo.lat, geo.lng);

        return InkWell(
          onTap: () => openInOpenStreetMap(context, geo.lat, geo.lng),
          borderRadius: BorderRadius.circular(12),
          child: ClipRRect(
            borderRadius: BorderRadius.circular(12),
            child: SizedBox(
              width: 220,
              height: 140,
              child: Stack(
                children: [
                  // IMPORTANT: The embedded map can intercept touch events.
                  // We disable pointer events so the InkWell tap works reliably.
                  IgnorePointer(
                    child: FlutterMap(
                      options: MapOptions(
                        initialCenter: center,
                        initialZoom: 15,
                        interactionOptions: const InteractionOptions(
                          flags: InteractiveFlag.none,
                        ),
                      ),
                      children: [
                        TileLayer(
                          urlTemplate: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
                          userAgentPackageName: 'com.example.frontend',
                        ),
                        MarkerLayer(
                          markers: [
                            Marker(
                              point: center,
                              width: 40,
                              height: 40,
                              child: const Icon(Icons.location_on, color: Colors.red, size: 36),
                            ),
                          ],
                        ),
                      ],
                    ),
                  ),
                  Positioned(
                    left: 10,
                    top: 10,
                    child: DecoratedBox(
                      decoration: BoxDecoration(
                        color: Colors.black54,
                        borderRadius: BorderRadius.circular(999),
                      ),
                      child: Padding(
                        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
                        child: Text(
                          live ? (isExpired ? 'Live ended' : 'Live') : 'Location',
                          style: const TextStyle(color: Colors.white, fontSize: 12),
                        ),
                      ),
                    ),
                  ),
                  Positioned(
                    right: 10,
                    bottom: 10,
                    child: DecoratedBox(
                      decoration: BoxDecoration(
                        color: Colors.black54,
                        borderRadius: BorderRadius.circular(999),
                      ),
                      child: const Padding(
                        padding: EdgeInsets.symmetric(horizontal: 10, vertical: 6),
                        child: Row(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            Icon(Icons.open_in_new, color: Colors.white, size: 14),
                            SizedBox(width: 6),
                            Text('Open', style: TextStyle(color: Colors.white, fontSize: 12)),
                          ],
                        ),
                      ),
                    ),
                  ),
                ],
              ),
            ),
          ),
        );
      default:
        return const SizedBox.shrink();
    }
  }
  
  String _formatTime(DateTime time) {
    final now = DateTime.now();
    final today = DateTime(now.year, now.month, now.day);
    final messageDate = DateTime(time.year, time.month, time.day);
    
    if (messageDate == today) {
      // Today: Show time only (e.g., "14:30")
      final hour = time.hour;
      final minute = time.minute.toString().padLeft(2, '0');
      final period = hour >= 12 ? 'PM' : 'AM';
      final displayHour = hour > 12 ? hour - 12 : (hour == 0 ? 12 : hour);
      return '$displayHour:$minute $period';
    } else if (messageDate == today.subtract(const Duration(days: 1))) {
      // Yesterday: Show "Yesterday" and time
      final hour = time.hour;
      final minute = time.minute.toString().padLeft(2, '0');
      final period = hour >= 12 ? 'PM' : 'AM';
      final displayHour = hour > 12 ? hour - 12 : (hour == 0 ? 12 : hour);
      return 'Yesterday $displayHour:$minute $period';
    } else if (now.difference(messageDate).inDays < 7) {
      // This week: Show day name and time
      final days = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
      final dayName = days[time.weekday - 1];
      final hour = time.hour;
      final minute = time.minute.toString().padLeft(2, '0');
      final period = hour >= 12 ? 'PM' : 'AM';
      final displayHour = hour > 12 ? hour - 12 : (hour == 0 ? 12 : hour);
      return '$dayName $displayHour:$minute $period';
    } else {
      // Older: Show date and time
      final month = time.month.toString().padLeft(2, '0');
      final day = time.day.toString().padLeft(2, '0');
      final hour = time.hour;
      final minute = time.minute.toString().padLeft(2, '0');
      final period = hour >= 12 ? 'PM' : 'AM';
      final displayHour = hour > 12 ? hour - 12 : (hour == 0 ? 12 : hour);
      return '$day/$month $displayHour:$minute $period';
    }
  }
}
