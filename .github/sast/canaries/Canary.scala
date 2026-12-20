// A canary for the source scan (sast_scan.py): the scan runs Semgrep over this file with every rule set and fails when it
// does not report the weak digest (GitLab's rules) and the Java deserialization (this repository's rules), because a scan
// that has silently stopped detecting anything looks exactly like a clean one. Never compiled, never part of the real scan.
package canary

import java.io.{InputStream, ObjectInputStream}
import java.security.MessageDigest

object Canary {
  def weakDigest(data: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(data)

  def readObject(in: InputStream): AnyRef = new ObjectInputStream(in).readObject()
}
