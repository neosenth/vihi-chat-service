import 'dart:async';

import 'package:flutter_riverpod/flutter_riverpod.dart';

import 'chat_provider.dart';
import '../models/chat_models.dart';
import '../services/chat_service.dart';
import '../services/realtime_service.dart';

class PresenceState {
  final Map<String, bool> isOnlineByUserId;
  final Map<String, int> lastSeenAtByUserId; // unix seconds

  const PresenceState({
    this.isOnlineByUserId = const {},
    this.lastSeenAtByUserId = const {},
  });

  PresenceState copyWith({
    Map<String, bool>? isOnlineByUserId,
    Map<String, int>? lastSeenAtByUserId,
  }) {
    return PresenceState(
      isOnlineByUserId: isOnlineByUserId ?? this.isOnlineByUserId,
      lastSeenAtByUserId: lastSeenAtByUserId ?? this.lastSeenAtByUserId,
    );
  }
}

final presenceProvider = StateNotifierProvider<PresenceNotifier, PresenceState>((ref) {
  final rt = ref.watch(realtimeServiceProvider);
  final chat = ref.watch(chatServiceProvider);
  final notifier = PresenceNotifier(rt, chat);
  return notifier;
});

class PresenceNotifier extends StateNotifier<PresenceState> {
  final RealtimeService _rt;
  final ChatService _chat;
  final Set<String> _tracked = {};
  final Map<String, String> _usernameById = {};
  final Map<String, String> _idByUsername = {};
  final Set<String> _resolvingUsernames = {};

  StreamSubscription? _sub;

  PresenceNotifier(this._rt, this._chat) : super(const PresenceState()) {
    _sub = _rt.events.listen((evt) {
      if (evt.type != 'presence') return;
      final userId = evt.data['userId']?.toString() ?? '';
      if (userId.isEmpty) return;

      final isOnline = evt.data['isOnline'] == true;
      final lastSeenAt = (evt.data['lastSeenAt'] is num)
          ? (evt.data['lastSeenAt'] as num).toInt()
          : int.tryParse(evt.data['lastSeenAt']?.toString() ?? '');

      final nextOnline = Map<String, bool>.from(state.isOnlineByUserId);
      final nextLastSeen = Map<String, int>.from(state.lastSeenAtByUserId);

      void apply(String key) {
        if (key.trim().isEmpty) return;
        nextOnline[key] = isOnline;
        if (lastSeenAt != null && lastSeenAt > 0) {
          nextLastSeen[key] = lastSeenAt;
        }
      }

      // Always update by the raw userId coming from the realtime stream.
      apply(userId);

      // If we know the username for this id, also update presence keyed by username.
      final uname = _usernameById[userId];
      if (uname != null && uname.isNotEmpty) {
        apply(uname);
      }

      // If the stream sent a username (legacy), map it back to id and update both.
      final canonicalId = _idByUsername[userId];
      if (canonicalId != null && canonicalId.isNotEmpty) {
        apply(canonicalId);
        final canonicalUsername = _usernameById[canonicalId];
        if (canonicalUsername != null && canonicalUsername.isNotEmpty) {
          apply(canonicalUsername);
        }
      }

      state = state.copyWith(isOnlineByUserId: nextOnline, lastSeenAtByUserId: nextLastSeen);
    });
  }

  void trackUsers(Iterable<String> userIds) {
    final ids = userIds.where((e) => e.trim().isNotEmpty).toSet();
    if (ids.isEmpty) return;

    _tracked.addAll(ids);
  }

  /// Track participants and remember id <-> username mapping.
  ///
  /// This fixes "A sees B offline" when older conversations store username as user_id
  /// but realtime presence uses the canonical id (or vice versa).
  void trackParticipants(Iterable<Participant> participants) {
    for (final p in participants) {
      final id = p.userId.trim();
      final username = p.username.trim();
      if (id.isNotEmpty) {
        _tracked.add(id);
        if (username.isNotEmpty) {
          _usernameById[id] = username;
          _idByUsername[username] = id;
        }

        // Legacy fix: some older conversations stored username inside participant.userId.
        // Resolve it to the real user.id from the backend so presence can match.
        if (username.isNotEmpty && id == username) {
          _resolveUsernameToId(username);
        }
      } else if (username.isNotEmpty) {
        _tracked.add(username);
        _resolveUsernameToId(username);
      }
    }
  }

  bool _isDisposed = false;

  Future<void> _resolveUsernameToId(String username) async {
    final u = username.trim();
    if (u.isEmpty) return;
    if (_resolvingUsernames.contains(u)) return;
    _resolvingUsernames.add(u);
    try {
      // SearchUsers excludes current user, which is fine.
      final results = await _chat.searchUsers(u, limit: 5);
      if (_isDisposed) return;
      final match = results.where((x) => x.username == u).cast<User?>().firstWhere(
            (x) => x != null && x.id.isNotEmpty,
            orElse: () => null,
          );
      if (match == null) return;

      // Map canonical id -> username so presence events for id also update username-key.
      _usernameById[match.id] = u;
      _idByUsername[u] = match.id;

      // If we already have an online value for the canonical id, mirror it to username-key now.
      final online = state.isOnlineByUserId[match.id];
      if (online != null) {
        final nextOnline = Map<String, bool>.from(state.isOnlineByUserId)..[u] = online;
        state = state.copyWith(isOnlineByUserId: nextOnline);
      }
    } catch (_) {
      // ignore resolution failures
    } finally {
      _resolvingUsernames.remove(u);
    }
  }

  @override
  void dispose() {
    _isDisposed = true;
    _sub?.cancel();
    _sub = null;
    super.dispose();
  }
}

