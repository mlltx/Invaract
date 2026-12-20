// A canary for the bytecode scan (sast_scan.py): compiled when the scan runs, then analysed with SpotBugs and Find
// Security Bugs, which must report the path traversal. It fails the scan when they do not, since a scan that has silently
// stopped detecting anything looks exactly like a clean one. Never part of the real scan.
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;

public class Canary {
    public int firstByte(String name) throws IOException {
        File file = new File(name);
        try (FileInputStream in = new FileInputStream(file)) {
            return in.read();
        }
    }
}
