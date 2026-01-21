import 'package:flutter/material.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:http/http.dart' as http;
import 'dart:convert';
import '../config/app_config.dart';
import 'conversations_screen.dart';
import 'username_screen.dart';

class SplashScreen extends StatefulWidget {
  @override
  _SplashScreenState createState() => _SplashScreenState();
}

class _SplashScreenState extends State<SplashScreen> {
  
  @override
  void initState() {
    super.initState();
    _checkUsernameAndNavigate();
  }

  Future<void> _checkUsernameAndNavigate() async {
    await Future.delayed(const Duration(seconds: 2));
    
    if (!mounted) return;
    
    try {
      final prefs = await SharedPreferences.getInstance();
      final username = prefs.getString('username');
      final existingUserId = prefs.getString('user_id');
      
      if (!mounted) return;
      
      if (username == null || username.isEmpty) {
        Navigator.pushReplacement(
          context,
          MaterialPageRoute(builder: (context) => const UsernameScreen()),
        );
      } else {
        // Ensure we have a stable user_id. Without it, realtime presence won't match
        // conversation participant IDs (and users may appear offline).
        if (existingUserId == null || existingUserId.isEmpty) {
          String resolvedUserId = '';
          try {
            // Try to resolve existing user id from backend by username.
            final resp = await http
                .post(
                  Uri.parse('${AppConfig.apiBaseUrl}/api/users/search'),
                  headers: {'Content-Type': 'application/json'},
                  body: jsonEncode({'query': username, 'limit': 1}),
                )
                .timeout(const Duration(seconds: 5));
            if (resp.statusCode == 200) {
              final data = jsonDecode(resp.body);
              final users = (data['users'] as List?) ?? const [];
              if (users.isNotEmpty && users.first is Map) {
                final u = Map<String, dynamic>.from(users.first as Map);
                if ((u['username']?.toString() ?? '') == username) {
                  resolvedUserId = u['id']?.toString() ?? '';
                }
              }
            }
          } catch (_) {
            // Ignore and fall back below.
          }

          if (resolvedUserId.isEmpty) {
            // Fallback: use username as user_id (stable) and register/update backend.
            resolvedUserId = username;
            try {
              await http
                  .post(
                    Uri.parse('${AppConfig.apiBaseUrl}/api/users/register'),
                    headers: {'Content-Type': 'application/json'},
                    body: jsonEncode({'user_id': resolvedUserId, 'username': username}),
                  )
                  .timeout(const Duration(seconds: 5));
            } catch (_) {}
          }

          await prefs.setString('user_id', resolvedUserId);
        }

        Navigator.pushReplacement(
          context,
          MaterialPageRoute(builder: (context) => const ConversationsScreen()),
        );
      }
    } catch (e) {
      // If error, go to username screen
      if (mounted) {
        Navigator.pushReplacement(
          context,
          MaterialPageRoute(builder: (context) => const UsernameScreen()),
        );
      }
    }
  }
  
  @override
  Widget build(BuildContext context) {
    return Scaffold(
      body: Center(
        child: Column(
          mainAxisAlignment: MainAxisAlignment.center,
          children: [
            Icon(
              Icons.chat_bubble_outline,
              size: 80,
              color: Theme.of(context).primaryColor,
            ),
            const SizedBox(height: 24),
            const Text(
              'Vihi Chat',
              style: TextStyle(
                fontSize: 32,
                fontWeight: FontWeight.bold,
                color: Colors.green,
              ),
            ),
          ],
        ),
      ),
    );
  }
  
}
