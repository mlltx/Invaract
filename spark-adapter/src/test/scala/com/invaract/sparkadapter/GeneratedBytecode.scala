// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import java.io.{ByteArrayInputStream, InputStream}

import org.apache.xbean.asm9.{ClassWriter, Label, MethodVisitor, Opcodes}

/** Classes written with ASM, for `CodeIdentitySpec`: the same class name with two bodies, which no compiled source
  * can give a test (an edit inside a helper a function calls, a line number moved, a REPL cell's number). */
object GeneratedBytecode {

  /** A loader that serves `classes`' bytes as resources (`internal/Name` -> bytes) and loads nothing: what
    * `CodeIdentity` reads. */
  final class Serving(classes: Map[String, Array[Byte]], served: Boolean = true) extends ClassLoader(null) {
    override def getResourceAsStream(name: String): InputStream =
      if (served) classes.get(name.stripSuffix(".class")).map(new ByteArrayInputStream(_)).orNull else null
    override def findClass(name: String): Class[_] = classes.get(name.replace('.', '/')) match {
      case Some(bytes) => defineClass(name, bytes, 0, bytes.length)
      case None        => throw new ClassNotFoundException(name)
    }
  }

  /** `class <name> { public <name>() {} ; int value() { return <value>; } }`: an object that is not a function. */
  def plain(name: String, value: Int): Array[Byte] = {
    val cw = writer(name)
    val init = cw.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null)
    init.visitCode(); init.visitVarInsn(Opcodes.ALOAD, 0)
    init.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/Object", "<init>", "()V", false)
    init.visitInsn(Opcodes.RETURN); init.visitMaxs(0, 0); init.visitEnd()
    val m = cw.visitMethod(Opcodes.ACC_PUBLIC, "value", "()I", null, null)
    m.visitCode(); m.visitIntInsn(Opcodes.BIPUSH, value); m.visitInsn(Opcodes.IRETURN); m.visitMaxs(0, 0); m.visitEnd()
    cw.visitEnd()
    cw.toByteArray
  }

  /** A class with two static methods, `alpha` and `lambda$x$0`: the order a class's methods are read in. */
  def twoMethods(name: String): Array[Byte] = {
    val cw = writer(name)
    staticIntMethod(cw, "alpha") { mv => mv.visitVarInsn(Opcodes.ILOAD, 0) }
    staticIntMethod(cw, "lambda$x$0") { mv => mv.visitVarInsn(Opcodes.ILOAD, 0); mv.visitInsn(Opcodes.ICONST_1); mv.visitInsn(Opcodes.IADD) }
    cw.visitEnd()
    cw.toByteArray
  }

  private def writer(name: String, superName: String = "java/lang/Object", interfaces: Array[String] = null): ClassWriter = {
    val cw = new ClassWriter(ClassWriter.COMPUTE_FRAMES | ClassWriter.COMPUTE_MAXS) {
      override def getCommonSuperClass(a: String, b: String): String = "java/lang/Object"
    }
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, name, null, superName, interfaces)
    cw
  }

  private def staticIntMethod(cw: ClassWriter, name: String)(body: MethodVisitor => Unit): Unit = {
    val mv = cw.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC, name, "(I)I", null, null)
    mv.visitCode()
    body(mv)
    mv.visitInsn(Opcodes.IRETURN)
    mv.visitMaxs(0, 0)
    mv.visitEnd()
  }

  /** `class <name> { static int <method>(int x) { return x * factor; } }`, its one line numbered `line`, with a field
    * `unused` declared when `field`. */
  def helper(name: String, factor: Int, line: Int = 1, method: String = "f", field: Boolean = false): Array[Byte] = {
    val cw = writer(name)
    if (field) cw.visitField(Opcodes.ACC_PRIVATE, "unused", "I", null, null).visitEnd()
    cw.visitField(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC, "K", "I", null, null).visitEnd()
    staticIntMethod(cw, method) { mv =>
      val start = new Label
      mv.visitLabel(start)
      mv.visitLineNumber(line, start)
      mv.visitFieldInsn(Opcodes.GETSTATIC, name, "K", "I")
      mv.visitInsn(Opcodes.POP)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitIntInsn(Opcodes.BIPUSH, factor)
      mv.visitInsn(Opcodes.IMUL)
    }
    cw.visitEnd()
    cw.toByteArray
  }

  /** `class <name> { static int evaluate(int x) { return <helper>.<method>(x) + Math.abs(x); } }`. */
  def caller(name: String, helper: String, library: String = "abs", method: String = "f"): Array[Byte] = {
    val cw = writer(name)
    staticIntMethod(cw, "evaluate") { mv =>
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitMethodInsn(Opcodes.INVOKESTATIC, helper, method, "(I)I", false)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/Math", library, "(I)I", false)
      mv.visitInsn(Opcodes.IADD)
    }
    cw.visitEnd()
    cw.toByteArray
  }

  /** `class <name> extends <superName> { int evaluate(int x) { return this.f(x); } }` - a virtual call to a method the
    * superclass declares. */
  def subclass(name: String, superName: String): Array[Byte] = {
    val cw = writer(name, superName)
    val mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "evaluate", "(I)I", null, null)
    mv.visitCode()
    mv.visitVarInsn(Opcodes.ALOAD, 0)
    mv.visitVarInsn(Opcodes.ILOAD, 1)
    mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, name, "f", "(I)I", false)
    mv.visitInsn(Opcodes.IRETURN)
    mv.visitMaxs(0, 0)
    mv.visitEnd()
    cw.visitEnd()
    cw.toByteArray
  }

  /** `class <name> { int f(int x) { return x + add; } }`, `abstractF`: the method declared with no code. */
  def base(name: String, add: Int, abstractF: Boolean = false): Array[Byte] = {
    val cw = writer(name)
    if (abstractF) cw.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_ABSTRACT, "f", "(I)I", null, null).visitEnd()
    else {
      val mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "f", "(I)I", null, null)
      mv.visitCode()
      mv.visitFieldInsn(Opcodes.GETSTATIC, name, "K", "I")
      mv.visitInsn(Opcodes.POP)
      mv.visitVarInsn(Opcodes.ILOAD, 1)
      mv.visitIntInsn(Opcodes.BIPUSH, add)
      mv.visitInsn(Opcodes.IADD)
      mv.visitInsn(Opcodes.IRETURN)
      mv.visitMaxs(0, 0)
      mv.visitEnd()
    }
    cw.visitEnd()
    cw.toByteArray
  }

  /** `class <name>` with `m0` .. `m<count-1>`, each `return m<i+1>(x) + i` and the last `return x * 2`, except method
    * `edited`, whose constant is `value`: more methods than `CodeIdentity.MaxMethods`. */
  def chain(name: String, count: Int, edited: Int = -1, value: Int = 0): Array[Byte] = {
    val cw = writer(name)
    (0 until count).foreach { i =>
      val constant = if (i == edited) value else if (i == count - 1) 2 else i
      staticIntMethod(cw, s"m$i") { mv =>
        mv.visitVarInsn(Opcodes.ILOAD, 0)
        if (i == count - 1) { mv.visitIntInsn(Opcodes.SIPUSH, constant); mv.visitInsn(Opcodes.IMUL) }
        else {
          mv.visitMethodInsn(Opcodes.INVOKESTATIC, name, s"m${i + 1}", "(I)I", false)
          mv.visitIntInsn(Opcodes.SIPUSH, constant)
          mv.visitInsn(Opcodes.IADD)
        }
      }
    }
    cw.visitEnd()
    cw.toByteArray
  }

  /** `class <name> { static int f(int x) { return x <= 0 ? 0 : f(x - 1) + 1; } }`: a method that calls itself, with a
    * branch, a switch, a loop counter, a constant, a type check and an exception handler, so every kind of instruction
    * the walk writes is in it. */
  def recursive(name: String, constant: String): Array[Byte] = {
    val cw = writer(name)
    staticIntMethod(cw, "f") { mv =>
      val positive = new Label
      val end = new Label
      val tryStart = new Label
      val tryEnd = new Label
      val handler = new Label
      val case0 = new Label
      val case1 = new Label
      val dflt = new Label
      mv.visitTryCatchBlock(tryStart, tryEnd, handler, "java/lang/RuntimeException")
      mv.visitLabel(tryStart)
      mv.visitLdcInsn(constant)
      mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/String")
      mv.visitInsn(Opcodes.POP)
      mv.visitLdcInsn(Integer.valueOf(100000))
      mv.visitInsn(Opcodes.POP)
      mv.visitLdcInsn(org.apache.xbean.asm9.Type.getType("Ljava/lang/String;"))
      mv.visitInsn(Opcodes.POP)
      mv.visitLabel(tryEnd)
      mv.visitJumpInsn(Opcodes.GOTO, end)
      mv.visitLabel(handler)
      mv.visitInsn(Opcodes.POP)
      mv.visitLabel(end)
      mv.visitIincInsn(0, 0)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitTableSwitchInsn(0, 1, dflt, case0, case1)
      mv.visitLabel(case0)
      mv.visitLabel(case1)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitLookupSwitchInsn(dflt, Array(7), Array(dflt))
      mv.visitLabel(dflt)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitJumpInsn(Opcodes.IFGT, positive)
      mv.visitInsn(Opcodes.ICONST_0)
      mv.visitInsn(Opcodes.IRETURN)
      mv.visitLabel(positive)
      mv.visitIntInsn(Opcodes.BIPUSH, 2)
      mv.visitMultiANewArrayInsn("[[I", 1)
      mv.visitInsn(Opcodes.POP)
      mv.visitFieldInsn(Opcodes.GETSTATIC, "java/lang/System", "out", "Ljava/io/PrintStream;")
      mv.visitInsn(Opcodes.POP)
      mv.visitVarInsn(Opcodes.ILOAD, 0)
      mv.visitInsn(Opcodes.ICONST_1)
      mv.visitInsn(Opcodes.ISUB)
      mv.visitMethodInsn(Opcodes.INVOKESTATIC, name, "f", "(I)I", false)
      mv.visitInsn(Opcodes.ICONST_1)
      mv.visitInsn(Opcodes.IADD)
    }
    cw.visitEnd()
    cw.toByteArray
  }
}
