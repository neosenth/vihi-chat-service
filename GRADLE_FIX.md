# Fixing Gradle "Duplicate root element android" Error

This error is caused by VS Code's Java extension trying to parse the Android project. Follow these steps to fix it:

## Quick Fix (Recommended)

1. **Reload VS Code Window:**
   - Press `Ctrl+Shift+P` (or `Cmd+Shift+P` on Mac)
   - Type: `Developer: Reload Window`
   - Press Enter

2. **Clean Java Workspace:**
   - Press `Ctrl+Shift+P`
   - Type: `Java: Clean Java Language Server Workspace`
   - Press Enter
   - Select "Restart and delete"

3. **Reload Gradle Project (if using Java extension):**
   - Press `Ctrl+Shift+P`
   - Type: `Java: Reload Projects`
   - Press Enter

## Alternative: Disable Java Extension for Flutter Projects

If you're only working with Flutter/Dart and don't need Java/Kotlin support:

1. Open Extensions (`Ctrl+Shift+X`)
2. Search for "Extension Pack for Java"
3. Click "Disable" or "Uninstall"

The error won't affect your Flutter app - it's just an IDE warning.

## Why This Happens

- VS Code's Java extension auto-discovers Gradle projects
- It sees the `android` directory and tries to import it
- Flutter projects have a special structure that confuses the Java extension
- This is a false positive - your app builds and runs fine

## Verify It's Fixed

After reloading, the error should disappear. If it persists:

1. Close VS Code completely
2. Delete `.vscode` folder in workspace root (if you want to reset all settings)
3. Reopen VS Code

Your Flutter app will work perfectly regardless of this warning!
