// The checker (PythonIoCheck) is a program of its own, run by the Python package: it is assembled into one jar, which the
// native-image build (CI's pythonio-native-checker job) compiles ahead of time into a native program.
// 2.5.0: its jarjar (1.18) no longer depends on Ant or plexus-utils, which 2.1.1's brought at versions with
// advisories (docs/CVE_REMEDIATION.md, section 7ah).
addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.5.0")
