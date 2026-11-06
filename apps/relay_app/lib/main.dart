import 'dart:async';

import 'package:flutter/foundation.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';

import 'dart:io';

import 'package:file_selector/file_selector.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:image_picker/image_picker.dart';
import 'package:open_filex/open_filex.dart';
import 'package:path_provider/path_provider.dart';

import 'src/rust/api/node.dart' as relay;
import 'src/rust/frb_generated.dart';

/// Port the in-app node serves on. The Bluetooth RFCOMM adapter (Kotlin)
/// pipes connections here; hotspot/LAN peers dial it directly.
const nodePort = 47001;

const _bt = MethodChannel('relay/bt');
const _ble = MethodChannel('relay/ble');

/// BLE discovery: Kotlin only touches the radio; the core builds the advert
/// and decides whom to dial. Peers met this way sync over an L2CAP channel.
Future<void> startBleDiscovery() async {
  _ble.setMethodCallHandler((call) async {
    if (call.method != 'beacon') return;
    final addr = call.arguments['addr'] as String;
    final psm = await relay.bleShouldDial(
      beacon: call.arguments['beacon'] as Uint8List,
    );
    if (psm == null) return;
    try {
      final port = await _ble.invokeMethod<int>('dial', {
        'addr': addr,
        'psm': psm,
      });
      await relay.syncWith(target: '127.0.0.1:$port');
    } catch (e) {
      debugPrint('ble $addr: $e');
    }
  });
  final psm = await _ble.invokeMethod<int>('start');
  await _ble.invokeMethod('advertise', await relay.bleBeacon(psm: psm!));
}

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await RustLib.init();
  runApp(const RelayApp());
}

class RelayApp extends StatelessWidget {
  const RelayApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Relay',
      theme: ThemeData(colorSchemeSeed: Colors.teal, useMaterial3: true),
      darkTheme: ThemeData(
        colorSchemeSeed: Colors.teal,
        brightness: Brightness.dark,
        useMaterial3: true,
      ),
      home: const HomePage(),
    );
  }
}

/// Loads the identity from platform secure storage (Android Keystore /
/// Windows DPAPI), creating one on first run, then opens the node.
Future<relay.NodeInfo> startNode() async {
  const storage = FlutterSecureStorage();
  var secret = await storage.read(key: 'identity');
  if (secret == null) {
    secret = relay.generateIdentity();
    await storage.write(key: 'identity', value: secret);
  }
  final dir = await getApplicationSupportDirectory();
  final info = await relay.openNode(dataDir: dir.path, secretHex: secret);
  await relay.startServer(port: nodePort);
  await relay.startDiscovery(syncPort: nodePort);
  startBleDiscovery().catchError((e) => debugPrint('ble: $e'));
  // Public key bundle only (never the secret); lets device scripts add this node.
  if (kDebugMode) debugPrint('relay contact: ${info.contact}');
  return info;
}

/// Sync with `host:port` or `bt:<MAC>` (Bluetooth RFCOMM: Kotlin connects and
/// hands back a loopback port for the core to dial).
Future<String> syncTo(String target) async {
  var dial = target;
  if (target.startsWith('bt:')) {
    final port = await _bt.invokeMethod<int>('dial', target.substring(3));
    dial = '127.0.0.1:$port';
  }
  return relay.syncWith(target: dial);
}

class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  relay.NodeInfo? _info;
  String? _error;
  List<relay.ContactView> _contacts = [];
  String _name = '';
  final List<String> _log = [];
  final _target = TextEditingController();
  StreamSubscription<String>? _events;

  @override
  void initState() {
    super.initState();
    _start();
  }

  Future<void> _start() async {
    try {
      final info = await startNode();
      _events = relay.events().listen((line) {
        debugPrint('relay: $line'); // also to logcat for field debugging
        setState(() => _log.insert(0, line));
        _refresh();
      });
      final name = await relay.myName();
      setState(() {
        _info = info;
        _name = name;
      });
      await _refresh();
    } catch (e) {
      setState(() => _error = '$e');
    }
  }

  Future<void> _refresh() async {
    final c = await relay.contacts();
    if (mounted) setState(() => _contacts = c);
  }

  @override
  void dispose() {
    _events?.cancel();
    _target.dispose();
    super.dispose();
  }

  void _toast(String msg) =>
      ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(msg)));

  Future<void> _addContact() async {
    final contact = TextEditingController();
    final label = TextEditingController();
    final ok = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Add contact'),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            TextField(
              controller: contact,
              decoration: const InputDecoration(labelText: 'Contact string'),
              maxLines: 3,
            ),
            TextField(
              controller: label,
              decoration: const InputDecoration(labelText: 'Name'),
            ),
          ],
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('Add'),
          ),
        ],
      ),
    );
    if (ok != true) return;
    try {
      await relay.addContact(
        contact: contact.text.trim(),
        label: label.text.trim().isEmpty ? 'contact' : label.text.trim(),
      );
      await _refresh();
    } catch (e) {
      _toast('$e');
    }
  }

  Future<String?> _ask(String title, String initial, String hint) {
    final c = TextEditingController(text: initial);
    return showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: Text(title),
        content: TextField(
          controller: c,
          autofocus: true,
          maxLength: 32,
          decoration: InputDecoration(hintText: hint),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.pop(ctx, c.text.trim()),
            child: const Text('Save'),
          ),
        ],
      ),
    );
  }

  Future<void> _editName() async {
    final n = await _ask(
      'Your name',
      _name,
      'Any name. Nearby people see it. Not your real name.',
    );
    if (n == null) return;
    try {
      await relay.setName(name: n);
      final saved = await relay.myName();
      setState(() => _name = saved);
    } catch (e) {
      _toast('$e');
    }
  }

  Future<void> _contactMenu(relay.ContactView c) async {
    final action = await showModalBottomSheet<String>(
      context: context,
      builder: (ctx) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            ListTile(
              leading: const Icon(Icons.edit),
              title: const Text('Rename'),
              onTap: () => Navigator.pop(ctx, 'rename'),
            ),
            ListTile(
              leading: const Icon(Icons.delete),
              title: const Text('Remove contact and chat'),
              onTap: () => Navigator.pop(ctx, 'remove'),
            ),
          ],
        ),
      ),
    );
    try {
      if (action == 'rename') {
        final n = await _ask('Rename', c.label, 'Name');
        if (n == null || n.isEmpty) return;
        await relay.renameContact(peerId: c.peerId, label: n);
      } else if (action == 'remove') {
        if (!mounted) return;
        final yes = await showDialog<bool>(
          context: context,
          builder: (ctx) => AlertDialog(
            title: Text('Remove ${c.label}?'),
            content: const Text(
              'Deletes the contact and your chat. Cannot be undone.',
            ),
            actions: [
              TextButton(
                onPressed: () => Navigator.pop(ctx, false),
                child: const Text('Cancel'),
              ),
              FilledButton(
                onPressed: () => Navigator.pop(ctx, true),
                child: const Text('Remove'),
              ),
            ],
          ),
        );
        if (yes != true) return;
        await relay.removeContact(peerId: c.peerId);
      }
      await _refresh();
    } catch (e) {
      _toast('$e');
    }
  }

  Future<void> _sync() async {
    final target = _target.text.trim();
    if (target.isEmpty) return;
    try {
      await syncTo(target);
    } catch (e) {
      setState(() => _log.insert(0, '$target: $e'));
    }
  }

  @override
  Widget build(BuildContext context) {
    final info = _info;
    return Scaffold(
      appBar: AppBar(
        title: const Text('Relay'),
        actions: [
          IconButton(
            icon: const Icon(Icons.storage),
            tooltip: 'Storage',
            onPressed: () => Navigator.push(
              context,
              MaterialPageRoute(builder: (_) => const StoragePage()),
            ),
          ),
        ],
      ),
      floatingActionButton: info == null
          ? null
          : FloatingActionButton.extended(
              onPressed: _addContact,
              icon: const Icon(Icons.person_add),
              label: const Text('Add contact'),
            ),
      body: _error != null
          ? Center(child: Text('Could not start node:\n$_error'))
          : info == null
          ? const Center(child: CircularProgressIndicator())
          : ListView(
              padding: const EdgeInsets.all(16),
              children: [
                Card(
                  child: ListTile(
                    leading: const Icon(Icons.badge),
                    title: Text(_name.isEmpty ? 'Set your name' : _name),
                    subtitle: const Text(
                      'Shown to nearby people · tap to change',
                    ),
                    onTap: _editName,
                  ),
                ),
                Card(
                  child: ListTile(
                    title: const Text('My contact string'),
                    subtitle: Text(
                      'ID ${info.peerId.substring(0, 16)}… · serving on port $nodePort',
                    ),
                    trailing: IconButton(
                      icon: const Icon(Icons.copy),
                      tooltip: 'Copy',
                      onPressed: () {
                        Clipboard.setData(ClipboardData(text: info.contact));
                        _toast('Contact string copied');
                      },
                    ),
                  ),
                ),
                const SizedBox(height: 8),
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _target,
                        decoration: const InputDecoration(
                          labelText: 'Sync with ip:port',
                          hintText: 'host:47001 or bt:AA:BB:CC:DD:EE:FF',
                        ),
                      ),
                    ),
                    const SizedBox(width: 8),
                    FilledButton(onPressed: _sync, child: const Text('Sync')),
                  ],
                ),
                const SizedBox(height: 16),
                Text(
                  'Contacts',
                  style: Theme.of(context).textTheme.titleMedium,
                ),
                if (_contacts.isEmpty)
                  const Padding(
                    padding: EdgeInsets.symmetric(vertical: 8),
                    child: Text('No contacts yet. Paste a contact string.'),
                  ),
                for (final c in _contacts)
                  ListTile(
                    leading: const Icon(Icons.person),
                    title: Text(c.label),
                    subtitle: Text(
                      '${c.peerId.substring(0, 16)}… · ${c.status}',
                    ),
                    onTap: () => Navigator.push(
                      context,
                      MaterialPageRoute(builder: (_) => ChatPage(contact: c)),
                    ),
                    onLongPress: () => _contactMenu(c),
                  ),
                const SizedBox(height: 16),
                Text(
                  'Activity',
                  style: Theme.of(context).textTheme.titleMedium,
                ),
                for (final line in _log.take(20))
                  Padding(
                    padding: const EdgeInsets.symmetric(vertical: 2),
                    child: Text(
                      line,
                      style: Theme.of(context).textTheme.bodySmall,
                    ),
                  ),
              ],
            ),
    );
  }
}

class ChatPage extends StatefulWidget {
  const ChatPage({super.key, required this.contact});
  final relay.ContactView contact;

  @override
  State<ChatPage> createState() => _ChatPageState();
}

class _ChatPageState extends State<ChatPage> {
  List<relay.MessageView> _messages = [];
  final _text = TextEditingController();
  Timer? _poll;

  @override
  void initState() {
    super.initState();
    _load();
    // Messages arrive whenever a peer syncs with us; poll cheaply.
    _poll = Timer.periodic(const Duration(seconds: 2), (_) => _load());
  }

  @override
  void dispose() {
    _poll?.cancel();
    _text.dispose();
    super.dispose();
  }

  Future<void> _load() async {
    final m = await relay.messages(peerId: widget.contact.peerId);
    if (mounted) setState(() => _messages = m);
  }

  /// Pick a photo or video and send it encrypted; chunks move on next syncs.
  Future<void> _sendMedia() async {
    try {
      // Phones: system photo picker. Desktop: file dialog (image_picker's
      // Windows plugin has no photo-or-video pick).
      final f = Platform.isAndroid || Platform.isIOS
          ? await ImagePicker().pickMedia()
          : await openFile(
              acceptedTypeGroups: const [
                XTypeGroup(
                  label: 'Photos and videos',
                  extensions: [
                    'jpg',
                    'jpeg',
                    'png',
                    'webp',
                    'gif',
                    'heic',
                    'mp4',
                    'mov',
                    '3gp',
                  ],
                ),
              ],
            );
      if (f == null) return;
      await relay.sendFile(
        peerId: widget.contact.peerId,
        path: f.path,
        mime: f.mimeType ?? _mime(f.path),
      );
      await _load();
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('$e')));
      }
    }
  }

  static String _mime(String path) {
    final p = path.toLowerCase();
    if (p.endsWith('.mp4') || p.endsWith('.mov') || p.endsWith('.3gp')) {
      return 'video/mp4';
    }
    if (p.endsWith('.png')) return 'image/png';
    if (p.endsWith('.webp')) return 'image/webp';
    return 'image/jpeg';
  }

  /// Delete a message and its file. Unsent: cancels it. Copies already
  /// handed to a carrier or the recipient cannot be recalled.
  Future<void> _delete(relay.MessageView m) async {
    final yes = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Delete message?'),
        content: Text(
          m.outgoing && m.status == 'queued'
              ? 'Not sent yet: it will be cancelled.'
              : 'Removes it and its file from this phone. Copies others already have stay with them.',
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('Delete'),
          ),
        ],
      ),
    );
    if (yes != true) return;
    try {
      await relay.deleteMessage(messageId: m.id);
      await _load();
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('$e')));
      }
    }
  }

  Future<void> _send() async {
    final text = _text.text.trim();
    if (text.isEmpty) return;
    try {
      await relay.sendText(peerId: widget.contact.peerId, text: text);
      _text.clear();
      await _load();
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('$e')));
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Scaffold(
      appBar: AppBar(title: Text(widget.contact.label)),
      body: Column(
        children: [
          Expanded(
            child: ListView(
              padding: const EdgeInsets.all(12),
              children: [
                for (final m in _messages)
                  Align(
                    alignment: m.outgoing
                        ? Alignment.centerRight
                        : Alignment.centerLeft,
                    child: GestureDetector(
                      onLongPress: () => _delete(m),
                      child: Container(
                        margin: const EdgeInsets.symmetric(vertical: 4),
                        padding: const EdgeInsets.all(10),
                        constraints: const BoxConstraints(maxWidth: 300),
                        decoration: BoxDecoration(
                          color: m.outgoing
                              ? scheme.primaryContainer
                              : scheme.surfaceContainerHighest,
                          borderRadius: BorderRadius.circular(12),
                        ),
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.start,
                          children: [
                            MediaBubble(id: m.id, text: m.text),
                            if (m.outgoing)
                              Text(
                                m.status,
                                style: Theme.of(context).textTheme.labelSmall,
                              ),
                          ],
                        ),
                      ),
                    ),
                  ),
              ],
            ),
          ),
          SafeArea(
            child: Padding(
              padding: const EdgeInsets.all(8),
              child: Row(
                children: [
                  Expanded(
                    child: TextField(
                      controller: _text,
                      decoration: const InputDecoration(hintText: 'Message'),
                      onSubmitted: (_) => _send(),
                    ),
                  ),
                  IconButton(
                    icon: const Icon(Icons.photo),
                    onPressed: _sendMedia,
                  ),
                  IconButton(icon: const Icon(Icons.send), onPressed: _send),
                ],
              ),
            ),
          ),
        ],
      ),
    );
  }
}

/// Message body: plain text, or a photo/video with transfer progress.
class MediaBubble extends StatefulWidget {
  const MediaBubble({super.key, required this.id, required this.text});
  final String id;
  final String text;

  @override
  State<MediaBubble> createState() => _MediaBubbleState();
}

class _MediaBubbleState extends State<MediaBubble> {
  relay.MediaView? _media;

  @override
  void initState() {
    super.initState();
    _check();
  }

  @override
  void didUpdateWidget(MediaBubble old) {
    super.didUpdateWidget(old);
    if (_media?.path == null) _check(); // parent polls; refresh progress
  }

  Future<void> _check() async {
    try {
      final m = await relay.media(messageId: widget.id);
      if (mounted) setState(() => _media = m);
    } catch (_) {}
  }

  @override
  Widget build(BuildContext context) {
    final m = _media;
    if (m == null) return Text(widget.text);
    final path = m.path;
    // Tap opens the verified file in the phone's viewer / video player.
    if (path != null && m.mime.startsWith('image/')) {
      return GestureDetector(
        onTap: () => OpenFilex.open(path, type: m.mime),
        child: ClipRRect(
          borderRadius: BorderRadius.circular(8),
          child: Image.file(File(path), width: 240, fit: BoxFit.cover),
        ),
      );
    }
    if (path != null) {
      return TextButton.icon(
        onPressed: () => OpenFilex.open(path, type: m.mime),
        icon: Icon(
          m.mime.startsWith('video/')
              ? Icons.play_circle
              : Icons.insert_drive_file,
        ),
        label: Text('${m.name} (${(m.size.toInt() / 1024).ceil()} KB)'),
      );
    }
    final kb = (m.size.toInt() / 1024).ceil();
    final state = path != null
        ? 'saved: $path'
        : m.total == 0
        ? 'waiting for transfer'
        : '${m.have}/${m.total} chunks';
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Text('${m.name} ($kb KB)'),
        if (path == null && m.total > 0)
          SizedBox(
            width: 200,
            child: LinearProgressIndicator(value: m.have / m.total),
          ),
        Text(state, style: Theme.of(context).textTheme.labelSmall),
      ],
    );
  }
}

/// Storage: what Relay holds, for whom, how long; the "carry for others" switch.
class StoragePage extends StatefulWidget {
  const StoragePage({super.key});

  @override
  State<StoragePage> createState() => _StoragePageState();
}

class _StoragePageState extends State<StoragePage> {
  relay.StorageView? _s;
  static const _limitsMb = [50, 100, 200, 500, 1000, 2000, 5000];

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    final s = await relay.storage();
    if (mounted) setState(() => _s = s);
  }

  Future<void> _do(Future<void> Function() f) async {
    try {
      await f();
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('$e')));
      }
    }
    await _load();
  }

  static String _mb(BigInt b) {
    final mb = b.toDouble() / (1 << 20);
    return mb < 10 ? '${mb.toStringAsFixed(1)} MB' : '${mb.round()} MB';
  }

  @override
  Widget build(BuildContext context) {
    final s = _s;
    return Scaffold(
      appBar: AppBar(title: const Text('Storage')),
      body: s == null
          ? const Center(child: CircularProgressIndicator())
          : ListView(
              padding: const EdgeInsets.all(16),
              children: [
                ListTile(
                  leading: const Icon(Icons.photo_library),
                  title: const Text('Your photos and videos'),
                  trailing: Text(_mb(s.ownBytes)),
                ),
                ListTile(
                  leading: const Icon(Icons.local_shipping),
                  title: const Text('Carrying for others'),
                  subtitle: Text(
                    '${s.carriedCount} items, encrypted (you cannot read them)',
                  ),
                  trailing: Text(
                    '${_mb(s.carriedBytes)} / ${_mb(s.carryLimit)}',
                  ),
                ),
                const Divider(),
                SwitchListTile(
                  title: const Text('Carry messages for others'),
                  subtitle: const Text(
                    'Helps messages reach people out of range. Off deletes everything carried.',
                  ),
                  value: s.carrying,
                  onChanged: (v) => _do(() => relay.setCarrying(on_: v)),
                ),
                ListTile(
                  title: const Text('Space for others'),
                  trailing: DropdownButton<int>(
                    value: _limitsMb.contains(s.carryLimit.toInt() >> 20)
                        ? s.carryLimit.toInt() >> 20
                        : null,
                    hint: Text(_mb(s.carryLimit)),
                    items: [
                      for (final m in _limitsMb)
                        DropdownMenuItem(
                          value: m,
                          child: Text(m >= 1000 ? '${m ~/ 1000} GB' : '$m MB'),
                        ),
                    ],
                    onChanged: (m) => _do(
                      () => relay.setCarryLimit(bytes: BigInt.from(m!) << 20),
                    ),
                  ),
                ),
                ListTile(
                  title: const Text('Keep for'),
                  subtitle: const Text(
                    'How long carried items and your unsent messages are kept',
                  ),
                  trailing: DropdownButton<int>(
                    value: s.keepDays,
                    items: [
                      for (final d in const [1, 3, 7, 14, 30])
                        DropdownMenuItem(value: d, child: Text('$d days')),
                    ],
                    onChanged: (d) => _do(() => relay.setKeepDays(days: d!)),
                  ),
                ),
                const Padding(
                  padding: EdgeInsets.all(16),
                  child: Text(
                    'Deleting removes data from this phone only. Copies already '
                    'delivered or carried by others cannot be recalled. If every '
                    'phone holding a file deletes it or goes away, it is gone.',
                  ),
                ),
              ],
            ),
    );
  }
}
