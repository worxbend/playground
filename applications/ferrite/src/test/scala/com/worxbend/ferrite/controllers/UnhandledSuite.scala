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

package com.worxbend.ferrite.controllers

import com.worxbend.ferrite.web.view.Failure
import com.worxbend.ferrite.web.view.Presenter
import java.util.concurrent.atomic.AtomicReference
import munit.FunSuite
import play.api.http.Status
import play.api.mvc.Result
import play.api.mvc.Results
import play.api.test.FakeRequest
import play.api.test.Helpers.defaultAwaitTimeout
import play.api.test.Helpers.status
import scala.concurrent.ExecutionContext
import scala.concurrent.Future

/** A thrown action body and a failed `Future` must reach the reader as the same page.
  *
  * The controller suites only ever fail through a repository `Future`, so the `Try` around the by-name argument — the
  * path for a body that throws before it produces a `Future` — is pinned here. Without it that throw escapes the action
  * and Play answers with its own un-varied 500.
  */
final class UnhandledSuite extends FunSuite:

  private given ExecutionContext = ExecutionContext.parasitic

  private val BackUrl = "/events?v=1&device=kitchen-1"

  /** Runs `body` through [[Unhandled.recovered]] and returns the response with the model `render` was handed. */
  private def recover(body: => Future[Result]): (Future[Result], Option[Failure]) =
    val rendered = AtomicReference[Option[Failure]](None)
    val result = Unhandled.recovered(FakeRequest(), BackUrl)(body) { failure =>
      rendered.set(Some(failure))
      Results.Status(failure.status)(failure.title)
    }
    (result, rendered.get)

  test("a body that throws before producing a Future renders the unavailable page"):
    val (result, rendered) = recover(throw IllegalStateException("boom"))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assertEquals(rendered, Some(Presenter.unavailable(BackUrl)))

  test("a failed Future renders the same page"):
    val (result, rendered) = recover(Future.failed(java.sql.SQLException("statement timeout")))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assertEquals(rendered, Some(Presenter.unavailable(BackUrl)))

  test("a successful body passes through without rendering a failure"):
    val (result, rendered) = recover(Future.successful(Results.Ok))
    assertEquals(status(result), Status.OK)
    assertEquals(rendered, None)
