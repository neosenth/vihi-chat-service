class AppConfig {
  /// Set at build time with:
  /// `--dart-define=API_BASE_URL=http://192.168.1.50:8080`
  ///
  /// Default is Android emulator host machine.
  static const String apiBaseUrl =
      String.fromEnvironment('API_BASE_URL', defaultValue: 'http://10.0.2.2:8080');

  /// Normalize media URLs for the current environment.
  ///
  /// - If URL points directly at a MinIO bucket path (`/chat-media/`), route it
  ///   through the backend proxy (`/api/media/<objectKey>`) for Range support.
  /// - If URL uses localhost/127.0.0.1, replace with the current API host.
  static Uri normalizeMediaUri(String rawUrl) {
    final api = Uri.parse(apiBaseUrl);
    final u = Uri.tryParse(rawUrl);
    if (u == null) return Uri.parse(rawUrl);

    // Rewrite direct MinIO bucket URLs to backend proxy for video playback.
    if (u.path.contains('/chat-media/')) {
      final idx = u.path.indexOf('/chat-media/');
      final objectKey = u.path.substring(idx + '/chat-media/'.length);
      if (objectKey.isNotEmpty) {
        return Uri.parse('${api.toString().replaceAll(RegExp(r'/$'), '')}/api/media/$objectKey');
      }
    }

    // Rewrite localhost URLs to the configured API host.
    if (u.host == 'localhost' || u.host == '127.0.0.1') {
      return u.replace(host: api.host, port: api.hasPort ? api.port : null);
    }

    return u;
  }
}

