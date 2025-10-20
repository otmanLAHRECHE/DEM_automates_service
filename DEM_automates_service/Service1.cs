using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.ServiceProcess;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

using System.Web.Script.Serialization;
namespace DEM_automates_service
{


    public class ServiceConfig
    {
        public int port { get; set; } = 5000;
    }

    public class SimpleServer
    {
        private TcpListener listener;
        private readonly List<TcpClient> clients = new List<TcpClient>();
        private readonly object locker = new object();
        private volatile bool running = false;

        public int Port { get; private set; } = 2575;

        public void Start(int port)
        {
            lock (locker)
            {
                if (running) return;
                running = true;
            }

            Port = port;
            Directory.CreateDirectory(GetAppDataFolder());
            Directory.CreateDirectory(Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "HL7_messages"));
            Directory.CreateDirectory(Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "HL7_results"));

            listener = new TcpListener(IPAddress.Any, port);
            listener.Start();

            Thread acceptThread = new Thread(AcceptClients) { IsBackground = true };
            acceptThread.Start();
        }

        public void Stop()
        {
            lock (locker)
            {
                if (!running) return;
                running = false;
            }

            try { listener?.Stop(); } catch { }
            lock (clients)
            {
                foreach (var c in clients.ToArray())
                {
                    try { c.Close(); } catch { }
                }
                clients.Clear();
            }
        }

        private void AcceptClients()
        {
            while (running)
            {
                try
                {
                    var client = listener.AcceptTcpClient();
                    lock (clients) clients.Add(client);
                    Thread clientThread = new Thread(() => HandleClient(client)) { IsBackground = true };
                    clientThread.Start();
                }
                catch (SocketException)
                {
                    // likely listener stopped; exit loop if not running
                    if (!running) break;
                }
                catch (Exception ex)
                {
                    EventLog.WriteEntry("HL7_automates_service", "AcceptClients error: " + ex.Message, EventLogEntryType.Error);
                }
            }
        }

        private void HandleClient(TcpClient client)
        {
            NetworkStream stream = null;
            var assemble = new MemoryStream();
            try
            {
                stream = client.GetStream();
                byte[] readBuffer = new byte[4096];
                while (running && client.Connected)
                {
                    int bytesRead = stream.Read(readBuffer, 0, readBuffer.Length);
                    if (bytesRead == 0) break;
                    assemble.Write(readBuffer, 0, bytesRead);
                    byte[] bufferSoFar = assemble.ToArray();
                    int endIndex = FindMllpEnd(bufferSoFar);
                    while (endIndex >= 0)
                    {
                        int startIndex = FindMllpStart(bufferSoFar);
                        if (startIndex < 0) startIndex = 0;
                        int payloadStart = (startIndex >= 0 && bufferSoFar[startIndex] == 0x0B) ? startIndex + 1 : startIndex;
                        int payloadLength = endIndex - payloadStart + 1;
                        byte[] payloadBytes = new byte[payloadLength];
                        Array.Copy(bufferSoFar, payloadStart, payloadBytes, 0, payloadLength);
                        string hl7Text = Encoding.UTF8.GetString(payloadBytes).TrimEnd((char)0x1C, (char)0x0D, '\r', '\n');

                        string messageId = Guid.NewGuid().ToString();
                        SaveMessageToFile(messageId, hl7Text);
                        ProcessAndSaveResult(hl7Text, messageId);

                        int remaining = bufferSoFar.Length - (endIndex + 1);
                        byte[] newBuf = new byte[remaining];
                        if (remaining > 0) Array.Copy(bufferSoFar, endIndex + 1, newBuf, 0, remaining);
                        assemble.SetLength(0);
                        assemble.Write(newBuf, 0, newBuf.Length);
                        bufferSoFar = assemble.ToArray();
                        endIndex = FindMllpEnd(bufferSoFar);
                    }
                }
            }
            catch { /* network/read error treat as disconnect */ }
            finally
            {
                try { stream?.Close(); } catch { }
                try { client?.Close(); } catch { }
                lock (clients)
                {
                    if (client != null) clients.Remove(client);
                }
            }
        }

        private int FindMllpStart(byte[] buf)
        {
            for (int i = 0; i < buf.Length; i++) if (buf[i] == 0x0B) return i;
            return -1;
        }

        private int FindMllpEnd(byte[] buf)
        {
            for (int i = 0; i + 1 < buf.Length; i++) if (buf[i] == 0x1C && buf[i + 1] == 0x0D) return i;
            return -1;
        }

        private void SaveMessageToFile(string messageId, string message)
        {
            try
            {
                string folder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "HL7_messages");
                Directory.CreateDirectory(folder);
                string fileName = Path.Combine(folder, $"{messageId}.txt");
                string logEntry = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss} | ID={messageId} | {message}{Environment.NewLine}";
                File.AppendAllText(fileName, logEntry, Encoding.UTF8);
            }
            catch (Exception ex)
            {
                EventLog.WriteEntry("HL7_automates_service", "SaveMessageToFile error: " + ex.Message, EventLogEntryType.Error);
            }
        }

        // --- Parsing/Result saving (kept minimal and robust) ---
        private void ProcessAndSaveResult(string hl7Text, string messageId)
        {
            try
            {
                var res = ParseHL7ForResult(hl7Text);
                string devicePart = string.IsNullOrWhiteSpace(res.Device) ? "unkdevice" : MakeFileSystemSafe(res.Device);
                string patientPart = string.IsNullOrWhiteSpace(res.PatientName) ? "unkpatient" : MakeFileSystemSafe(res.PatientName);
                string fillerPart = string.IsNullOrWhiteSpace(res.FillerOrderNumber) ? "unkfiller" : MakeFileSystemSafe(res.FillerOrderNumber);
                string tsForFile = DateTime.Now.ToString("yyyyMMddHHmmss");
                if (!string.IsNullOrWhiteSpace(res.MessageTimestamp) && TryParseHl7Timestamp(res.MessageTimestamp, out DateTime parsed))
                    tsForFile = parsed.ToString("yyyyMMddHHmmss");

                string folder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "HL7_results");
                Directory.CreateDirectory(folder);
                string fileName = Path.Combine(folder, $"{devicePart}_{tsForFile}_{patientPart}_{fillerPart}.json");

                if (string.IsNullOrWhiteSpace(res.Device) || string.IsNullOrWhiteSpace(res.PatientName) || string.IsNullOrWhiteSpace(res.FillerOrderNumber))
                {
                    var reasons = new List<string>();
                    if (string.IsNullOrWhiteSpace(res.Device)) reasons.Add("missing or invalid device (MSH.3)");
                    if (string.IsNullOrWhiteSpace(res.PatientName)) reasons.Add("missing or invalid patient name (PID.5)");
                    if (string.IsNullOrWhiteSpace(res.FillerOrderNumber)) reasons.Add("missing or invalid filler order number (OBR.3)");
                    EventLog.WriteEntry("HL7_automates_service", $"Saved to {Path.GetFileName(fileName)} ID={messageId} Reason: {string.Join("; ", reasons)}", EventLogEntryType.Warning);
                }

                // Compose top-level JSON: metadata + each OBX as a top-level property
                var output = new Dictionary<string, object>
                {
                    ["device"] = res.Device ?? string.Empty,
                    ["messageTimestamp"] = res.MessageTimestamp ?? string.Empty,
                    ["patientName"] = res.PatientName ?? string.Empty,
                    ["fillerOrderNumber"] = res.FillerOrderNumber ?? string.Empty
                };

                var seen = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                foreach (var kv in res.Tests)
                {
                    string key = string.IsNullOrWhiteSpace(kv.Key) ? "UNKNOWN_TEST" : MakeFileSystemSafe(kv.Key);
                    if (!seen.ContainsKey(key)) seen[key] = 0; else seen[key]++;
                    string uniqueKey = seen[key] == 0 ? key : $"{key}_{seen[key]}";
                    // avoid collision with metadata keys
                    if (output.ContainsKey(uniqueKey)) uniqueKey = "test_" + uniqueKey;
                    output[uniqueKey] = kv.Value ?? string.Empty;
                }

                // Serialize using a simple JSON writer (avoid System.Text.Json incompat on older frameworks)
                var serializer = new JavaScriptSerializer();
                string json = serializer.Serialize(output);
                File.WriteAllText(fileName, json, Encoding.UTF8);
                EventLog.WriteEntry("HL7SimpleListener", $"Result saved: {fileName} (ID={messageId})", EventLogEntryType.Information);
            }
            catch (Exception ex)
            {
                EventLog.WriteEntry("HL7_automates_service", $"ProcessAndSaveResult error ID={messageId}: {ex.Message}", EventLogEntryType.Error);
            }
        }

        private (string Device, string MessageTimestamp, string PatientName, string FillerOrderNumber, Dictionary<string, string> Tests) ParseHL7ForResult(string message)
        {
            string device = "";
            string timestamp = "";
            string patient = "";
            string filler = "";
            var tests = new Dictionary<string, string>();
            var segments = message.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);
            foreach (var seg in segments)
            {
                if (seg.Length < 3) continue;
                string segId = seg.Substring(0, 3);
                var fields = seg.Split('|');
                if (segId == "MSH")
                {
                    if (fields.Length > 3) device = fields[3].Trim();
                    if (fields.Length > 7) timestamp = fields[7].Trim();
                }
                else if (segId == "PID")
                {
                    if (fields.Length > 5)
                    {
                        var comps = fields[5].Split('^');
                        string family = comps.Length > 0 ? comps[0].Trim() : "";
                        string given = comps.Length > 1 ? comps[1].Trim() : "";
                        patient = string.IsNullOrWhiteSpace(given) ? family : $"{given} {family}";
                    }
                }
                else if (segId == "OBR")
                {
                    if (fields.Length > 3)
                        filler = fields[3].Split('^', '~')[0].Trim();
                }
                else if (segId == "OBX")
                {
                    string testKey = "";
                    string testVal = "";
                    if (fields.Length > 4 && !string.IsNullOrWhiteSpace(fields[4])) testKey = fields[4].Trim(); // OBX.4 is test name in your messages
                    if (string.IsNullOrWhiteSpace(testKey) && fields.Length > 3) testKey = fields[3].Trim();
                    if (!string.IsNullOrWhiteSpace(testKey))
                    {
                        var kcomps = testKey.Split('^');
                        if (kcomps.Length > 1 && !string.IsNullOrWhiteSpace(kcomps[1])) testKey = kcomps[1].Trim(); else testKey = kcomps[0].Trim();
                    }
                    if (fields.Length > 5) testVal = fields[5].Trim();
                    if (string.IsNullOrWhiteSpace(testKey)) testKey = "UNKNOWN_TEST";
                    tests[testKey] = testVal ?? "";
                }
            }
            return (device, timestamp, patient, filler, tests);
        }

        private bool TryParseHl7Timestamp(string hl7Time, out DateTime result)
        {
            result = DateTime.MinValue;
            if (string.IsNullOrWhiteSpace(hl7Time)) return false;
            string candidate = Regex.Replace(hl7Time, @"([+-]\d{4})$", "");
            candidate = Regex.Replace(candidate, @"\.\d+$", "");
            string[] fmts = { "yyyyMMddHHmmss", "yyyyMMddHHmm", "yyyyMMddHH", "yyyyMMdd" };
            foreach (var f in fmts) if (DateTime.TryParseExact(candidate, f, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out result)) return true;
            return DateTime.TryParse(candidate, out result);
        }

        private string MakeFileSystemSafe(string input)
        {
            if (string.IsNullOrWhiteSpace(input)) return "UNKNOWN";
            string s = input.Trim();
            foreach (char c in Path.GetInvalidFileNameChars()) s = s.Replace(c, '_');
            s = Regex.Replace(s, @"\s+", "_");
            s = Regex.Replace(s, @"_+", "_");
            return s.Length > 100 ? s.Substring(0, 100) : s;
        }

        private static string GetAppDataFolder()
        {
            return Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "HL7Listener");
        }

        // Config helpers for the service
        public static ServiceConfig LoadConfig()
        {
            try
            {
                string folder = GetAppDataFolder();
                Directory.CreateDirectory(folder);
                string path = Path.Combine(folder, "config.json");
                if (!File.Exists(path))
                {
                    var def = new ServiceConfig();
                    var ser = new JavaScriptSerializer();
                    File.WriteAllText(path, ser.Serialize(def), Encoding.UTF8);
                    return def;
                }
                var json = File.ReadAllText(path, Encoding.UTF8);
                var serializer = new JavaScriptSerializer();
                return serializer.Deserialize<ServiceConfig>(json) ?? new ServiceConfig();
            }
            catch { return new ServiceConfig(); }
        }

        public static void SaveConfig(ServiceConfig cfg)
        {
            try
            {
                string folder = GetAppDataFolder();
                Directory.CreateDirectory(folder);
                string path = Path.Combine(folder, "config.json");
                var ser = new JavaScriptSerializer();
                File.WriteAllText(path, ser.Serialize(cfg), Encoding.UTF8);
            }
            catch { }
        }
    }
    public partial class Service1 : ServiceBase
    {
        private SimpleServer server;
        private Thread watcherThread;
        private FileSystemWatcher watcher;
        private int currentPort;
        public Service1()
        {
            ServiceName = "HL7SimpleListener";
            CanStop = true;
            CanPauseAndContinue = false;
            AutoLog = false;
        }

        protected override void OnStart(string[] args)
        {
            try
            {
                var cfg = SimpleServer.LoadConfig();
                currentPort = cfg.port;
                server = new SimpleServer();
                server.Start(currentPort);

                // watch config file for changes
                string folder = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "HL7Listener");
                watcher = new FileSystemWatcher(folder, "config.json");
                watcher.Changed += OnConfigChanged;
                watcher.EnableRaisingEvents = true;

                EventLog.WriteEntry(ServiceName, $"Service started on port {currentPort}", EventLogEntryType.Information);
            }
            catch (Exception ex)
            {
                EventLog.WriteEntry(ServiceName, "OnStart failed: " + ex.Message, EventLogEntryType.Error);
                throw;
            }
        }
        private void OnConfigChanged(object sender, FileSystemEventArgs e)
        {
            // small debounce: wait briefly then reload
            Thread.Sleep(500);
            try
            {
                var cfg = SimpleServer.LoadConfig();
                if (cfg.port != currentPort)
                {
                    // restart server with new port
                    server.Stop();
                    Thread.Sleep(200);
                    server = new SimpleServer();
                    server.Start(cfg.port);
                    currentPort = cfg.port;
                    EventLog.WriteEntry(ServiceName, $"Port changed; restarted service on port {currentPort}", EventLogEntryType.Information);
                }
            }
            catch (Exception ex)
            {
                EventLog.WriteEntry(ServiceName, "Config reload failed: " + ex.Message, EventLogEntryType.Error);
            }
        }

        protected override void OnStop()
        {
            try
            {
                watcher?.Dispose();
                server?.Stop();
                EventLog.WriteEntry(ServiceName, "Service stopped", EventLogEntryType.Information);
            }
            catch (Exception ex)
            {
                EventLog.WriteEntry(ServiceName, "OnStop failed: " + ex.Message, EventLogEntryType.Error);
            }
        }

        public void RunAsConsole()
        {
            OnStart(null);
            Console.WriteLine("Service running in console.");
            Console.ReadLine();
            OnStop();
        }
    }

    
}
