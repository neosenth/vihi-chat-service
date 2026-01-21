import 'package:flutter/material.dart';
import 'package:flutter/foundation.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:google_fonts/google_fonts.dart';
import 'providers/chat_provider.dart';
import 'providers/presence_provider.dart';
import 'screens/splash_screen.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();

  // Avoid a "black screen" in release when an exception happens during build.
  ErrorWidget.builder = (FlutterErrorDetails details) {
    final msg = kReleaseMode ? 'Something went wrong.' : details.exceptionAsString();
    return Material(
      color: Colors.white,
      child: Center(
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Text(
            msg,
            textAlign: TextAlign.center,
            style: const TextStyle(color: Colors.black87),
          ),
        ),
      ),
    );
  };

  runApp(const ProviderScope(child: VihiChatApp()));
}

class VihiChatApp extends ConsumerStatefulWidget {
  const VihiChatApp({super.key});

  @override
  ConsumerState<VihiChatApp> createState() => _VihiChatAppState();
}

class _VihiChatAppState extends ConsumerState<VihiChatApp> {
  @override
  void initState() {
    super.initState();
    // Start background services after first frame so an early failure
    // can't prevent the app from rendering anything.
    WidgetsBinding.instance.addPostFrameCallback((_) {
      try {
        ref.read(realtimeServiceProvider);
        ref.read(presenceProvider);
      } catch (e) {
        debugPrint('App init error: $e');
      }
    });
  }

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Vihi Chat',
      theme: ThemeData(
        primarySwatch: Colors.green,
        fontFamily: GoogleFonts.roboto().fontFamily,
        appBarTheme: AppBarTheme(
          backgroundColor: Colors.green,
          foregroundColor: Colors.white,
          elevation: 0,
        ),
      ),
      home: SplashScreen(),
      debugShowCheckedModeBanner: false,
    );
  }
}
