import 'dart:async';

import 'package:flutter/material.dart';
import 'package:just_audio/just_audio.dart';

class VoiceNotePlayer extends StatefulWidget {
  final String url;
  final bool isMe;

  const VoiceNotePlayer({
    super.key,
    required this.url,
    required this.isMe,
  });

  @override
  State<VoiceNotePlayer> createState() => _VoiceNotePlayerState();
}

class _VoiceNotePlayerState extends State<VoiceNotePlayer> {
  final AudioPlayer _player = AudioPlayer();
  Object? _error;
  Duration _duration = Duration.zero;
  Duration _position = Duration.zero;
  StreamSubscription<Duration>? _posSub;
  StreamSubscription<Duration?>? _durSub;

  @override
  void initState() {
    super.initState();
    _init();
  }

  Future<void> _init() async {
    try {
      await _player.setUrl(widget.url);
      _durSub = _player.durationStream.listen((d) {
        if (!mounted) return;
        setState(() => _duration = d ?? Duration.zero);
      });
      _posSub = _player.positionStream.listen((p) {
        if (!mounted) return;
        setState(() => _position = p);
      });
    } catch (e) {
      if (!mounted) return;
      setState(() => _error = e);
    }
  }

  @override
  void dispose() {
    _posSub?.cancel();
    _durSub?.cancel();
    _player.dispose();
    super.dispose();
  }

  String _fmt(Duration d) {
    final total = d.inSeconds;
    final m = (total ~/ 60).toString().padLeft(1, '0');
    final s = (total % 60).toString().padLeft(2, '0');
    return '$m:$s';
  }

  @override
  Widget build(BuildContext context) {
    final fg = widget.isMe ? Colors.white : Colors.black87;
    final sub = widget.isMe ? Colors.white70 : (Colors.grey[700] ?? Colors.grey);

    if (_error != null) {
      return Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          Icon(Icons.error_outline, color: sub, size: 18),
          const SizedBox(width: 8),
          Text('Could not load audio', style: TextStyle(color: sub, fontSize: 12)),
        ],
      );
    }

    return StreamBuilder<PlayerState>(
      stream: _player.playerStateStream,
      builder: (context, snap) {
        final state = snap.data;
        final playing = state?.playing == true;
        final processing = state?.processingState == ProcessingState.loading ||
            state?.processingState == ProcessingState.buffering;

        final maxMs = _duration.inMilliseconds;
        final posMs = _position.inMilliseconds.clamp(0, maxMs == 0 ? 0 : maxMs);

        return Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            IconButton(
              iconSize: 28,
              padding: EdgeInsets.zero,
              constraints: const BoxConstraints(minWidth: 36, minHeight: 36),
              onPressed: processing
                  ? null
                  : () async {
                      if (playing) {
                        await _player.pause();
                      } else {
                        // If already at the end, restart.
                        if (_duration != Duration.zero && _position >= _duration) {
                          await _player.seek(Duration.zero);
                        }
                        await _player.play();
                      }
                    },
              icon: processing
                  ? SizedBox(
                      width: 20,
                      height: 20,
                      child: CircularProgressIndicator(strokeWidth: 2, color: fg),
                    )
                  : Icon(playing ? Icons.pause_circle_filled : Icons.play_circle_fill, color: fg),
            ),
            const SizedBox(width: 6),
            SizedBox(
              width: 140,
              child: Column(
                mainAxisSize: MainAxisSize.min,
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  SliderTheme(
                    data: SliderTheme.of(context).copyWith(
                      trackHeight: 2,
                      thumbShape: const RoundSliderThumbShape(enabledThumbRadius: 6),
                      overlayShape: const RoundSliderOverlayShape(overlayRadius: 10),
                    ),
                    child: Slider(
                      value: maxMs == 0 ? 0 : posMs.toDouble(),
                      min: 0,
                      max: maxMs == 0 ? 1 : maxMs.toDouble(),
                      onChanged: (v) async {
                        if (maxMs == 0) return;
                        await _player.seek(Duration(milliseconds: v.toInt()));
                      },
                      activeColor: fg,
                      inactiveColor: sub.withOpacity(0.35),
                    ),
                  ),
                  Padding(
                    padding: const EdgeInsets.only(left: 4),
                    child: Text(
                      '${_fmt(_position)} / ${_fmt(_duration)}',
                      style: TextStyle(color: sub, fontSize: 11),
                    ),
                  ),
                ],
              ),
            ),
          ],
        );
      },
    );
  }
}

