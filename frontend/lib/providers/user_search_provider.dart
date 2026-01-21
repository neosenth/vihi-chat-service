import 'package:flutter_riverpod/flutter_riverpod.dart';
import '../models/chat_models.dart';
import '../services/chat_service.dart';
import 'chat_provider.dart';

class UserSearchState {
  final List<User> users;
  final bool isLoading;
  final String? error;
  final String query;

  UserSearchState({
    this.users = const [],
    this.isLoading = false,
    this.error,
    this.query = '',
  });

  UserSearchState copyWith({
    List<User>? users,
    bool? isLoading,
    String? error,
    String? query,
  }) {
    return UserSearchState(
      users: users ?? this.users,
      isLoading: isLoading ?? this.isLoading,
      error: error ?? this.error,
      query: query ?? this.query,
    );
  }
}

class UserSearchNotifier extends StateNotifier<UserSearchState> {
  final ChatService _chatService;
  bool _isPolling = false;
  String? _pollingQuery;
  bool _isDisposed = false;

  UserSearchNotifier(this._chatService) : super(UserSearchState());

  @override
  void dispose() {
    _isDisposed = true;
    _isPolling = false;
    _pollingQuery = null;
    super.dispose();
  }

  Future<void> searchUsers(String query, {bool isPolling = false}) async {
    if (_isDisposed) return;
    
    final trimmedQuery = query.trim();
    
    try {
      if (!isPolling) {
        if (_isDisposed) return;
        state = state.copyWith(isLoading: true, error: null, query: trimmedQuery);
      }
      final users = await _chatService.searchUsers(trimmedQuery);
      // Only update if still polling for same query or not polling, and not disposed
      if (_isDisposed) return;
      if (!isPolling || (_isPolling && _pollingQuery == trimmedQuery)) {
        if (_isDisposed) return;
        state = state.copyWith(users: users, isLoading: false, query: trimmedQuery, error: null);
      }
    } catch (e) {
      // During polling, silently fail - don't update error state
      if (isPolling) {
        return;
      }
      if (_isDisposed) return;
      state = state.copyWith(
        isLoading: false, 
        error: e.toString(),
        query: trimmedQuery,
      );
    }
  }

  void clearSearch() {
    if (_isDisposed) return;
    state = UserSearchState();
  }

  void startPollingOnlineStatus(String query) {
    if (_isDisposed) return;
    if (_isPolling && _pollingQuery == query) {
      return; // Already polling for this query
    }
    _isPolling = true;
    _pollingQuery = query;
    _pollOnlineStatus(query);
  }

  void _pollOnlineStatus(String query) async {
    if (_isDisposed || !_isPolling || query != _pollingQuery) {
      return; // Polling was stopped, query changed, or disposed
    }
    
    await Future.delayed(const Duration(seconds: 5));
    
    // Check if polling should continue
    if (_isDisposed || !_isPolling || query != _pollingQuery) {
      return; // Polling was stopped, query changed, or disposed
    }
    
    try {
      // Only update state if still polling and not disposed
      if (_isPolling && query == _pollingQuery && !_isDisposed) {
        await searchUsers(query, isPolling: true);
      }
    } catch (e) {
      // Silently handle errors during polling - don't update state
      // Connection timeouts are expected if backend is not running
      if (e.toString().contains('Connection timed out') || e.toString().contains('TimeoutException')) {
        // Backend not available, stop polling
        _isPolling = false;
        _pollingQuery = null;
        return;
      }
    }
    
    // Continue polling if still active and not disposed
    if (!_isDisposed && _isPolling && query == _pollingQuery) {
      _pollOnlineStatus(query);
    } else {
      // Stop polling if conditions not met
      _isPolling = false;
      _pollingQuery = null;
    }
  }

  void stopPolling() {
    _isPolling = false;
    _pollingQuery = null;
  }
}

final userSearchProvider = StateNotifierProvider<UserSearchNotifier, UserSearchState>((ref) {
  return UserSearchNotifier(ref.watch(chatServiceProvider));
});
