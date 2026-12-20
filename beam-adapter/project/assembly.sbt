// The Beam Python adapter's checker (PortableCheck) is a program of its own, run by the Python package: it is assembled into one jar.
// 2.5.0: its jarjar (1.18) no longer depends on Ant or plexus-utils, which 2.1.1's brought at versions with
// advisories (docs/CVE_REMEDIATION.md, section 7ah).
addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.5.0")
