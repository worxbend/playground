/*
 * Copyright (c) 2020 Worxbend
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 * the Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
 * IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package com.worxbend.kernel.event

/** `Binary`'s guards.
  *
  * Each one defends a promise a caller relies on without checking: a malformed `data_base64` is a `Left`, not a throw;
  * a preview never over- or under-runs; a log line never carries the bytes; and no array handed in or out can rewrite a
  * stored event.
  */
final class BinarySuite extends munit.FunSuite:

  private val threeBytes = Binary.copyOf(Array[Byte](1, 2, 3))

  test("an illegal base64 character is a Left with the data_base64 prefix"):
    val result = Binary.fromBase64("AAE!")
    assert(result.left.exists(_.startsWith("data_base64 is not valid base64: ")), clue(result))

  test("trailing garbage after padding is refused, not ignored"):
    val result = Binary.fromBase64("AQID=x")
    assert(result.left.exists(_.startsWith("data_base64 is not valid base64: ")), clue(result))

  test("valid base64 round-trips"):
    assertEquals(Binary.fromBase64(threeBytes.base64), Right(threeBytes))

  test("copyPrefix clamps a negative limit to empty and an oversized one to the length"):
    assertEquals(threeBytes.copyPrefix(-1).toVector, Vector.empty[Byte])
    assertEquals(threeBytes.copyPrefix(10).toVector, Vector[Byte](1, 2, 3))
    assertEquals(threeBytes.copyPrefix(2).toVector, Vector[Byte](1, 2))

  test("toString reports the length and never the bytes"):
    assertEquals(threeBytes.toString, "Binary(3 bytes)")

  test("mutating copyOf's input leaves the Binary unchanged"):
    val input = Array[Byte](1, 2, 3)
    val binary = Binary.copyOf(input)
    input(0) = 9
    assertEquals(binary, threeBytes)

  test("mutating toArray's output leaves the Binary unchanged"):
    val output = threeBytes.toArray
    output(0) = 9
    assertEquals(threeBytes.toArray.toVector, Vector[Byte](1, 2, 3))
