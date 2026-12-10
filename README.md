# STREET CRICKET LIVE
## 1. Deploy the backend (needed by the app)
`node server.js` (PORT env supported) or `docker build -t scl . && docker run -p 3000:3000 -v scl-data:/app scl`.
Host on any HTTPS-capable Node host (Render, Railway, Fly.io, VPS). Keep `data.json` on a persistent disk.
## 2. Point the app at it
Edit `android/gradle.properties` -> `SERVER_URL=https://your-domain.com` (default http://10.0.2.2:3000 = emulator -> your PC).
## 3. Build the APK (pick one)
- **Android Studio**: File > Open `android/` > let it sync > Build > Build APK(s). Output: `app/build/outputs/apk/debug/app-debug.apk`.
- **GitHub Actions**: push this folder to a repo; workflow "Build Android APK" uploads the APK as an artifact.
- **CLI**: `cd android && gradle assembleDebug` (JDK 17 + Android SDK 34, Gradle 8.7).
## 4. Play Store release
Build > Generate Signed Bundle/APK (AAB) in Android Studio with your own keystore.
