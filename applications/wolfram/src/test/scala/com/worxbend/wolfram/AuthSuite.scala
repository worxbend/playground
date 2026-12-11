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

package com.worxbend.wolfram

import com.worxbend.observability.AuthMetrics
import com.worxbend.observability.Meters
import munit.FunSuite
import scala.concurrent.duration.DurationInt

/** Token verification.
  *
  * **Every test here signs a real token and verifies it with a real key.** A stubbed verifier would prove that the
  * plumbing calls something; it would not prove that a tampered signature, an expired token or a swapped algorithm is
  * refused — and those are the only properties an auth layer has. The clock is fixed so `exp` sits deterministically on
  * one side of "now" rather than depending on how long the suite took to get here.
  */
final class AuthSuite extends FunSuite:

  private val verifier = Tokens.verifier()

  private def refuse(token: String): AuthProblem = refusalOf(verifier.verify(Some(token)))

  private def refusalOf(result: Either[AuthProblem, Principal]): AuthProblem =
    result.swap.getOrElse(fail(s"expected a refusal, got $result"))

  /** Matched, not type-tested, so a failure prints the problem it actually got. */
  private def assertUnauthenticated(problem: AuthProblem): Unit =
    problem match
      case AuthProblem.Unauthenticated(_) => ()
      case other                          => fail(s"expected Unauthenticated, got $other")

  private def assertForbidden(problem: AuthProblem): Unit =
    problem match
      case AuthProblem.Forbidden(_) => ()
      case other                    => fail(s"expected Forbidden, got $other")

  // --- the happy path ------------------------------------------------------------------------------------------

  test("a well-formed token yields the principal its claims describe"):
    val principal = verifier.verify(Some(Tokens.signed())).getOrElse(fail("expected a principal"))
    assertEquals(principal.subject, "producer-1")
    assert(principal.hasScope(JwtVerifier.PublishScope))

  test("scopes are read from a space-delimited string, a JSON array, or `scp`"):
    // Three shapes because three issuers in the wild produce three shapes, and a token that verifies but whose scope
    // set comes back empty is a 403 nobody can explain.
    def claimWith(content: String): pdi.jwt.JwtClaim =
      pdi.jwt.JwtClaim(content = content, subject = Some("s"))
    val both = Set(JwtVerifier.PublishScope, "events:read")
    val shapes = List(
      """{"scope":"events:write events:read"}""" -> both,
      """{"scope":["events:write","events:read"]}""" -> both,
      """{"scp":["events:write"]}""" -> Set(JwtVerifier.PublishScope)
    )
    shapes.foreach: (content, expected) =>
      assertEquals(JwtVerifier.scopesOf(claimWith(content)), expected, content)

  // --- refusals ------------------------------------------------------------------------------------------------

  test("no credential is UNAUTHENTICATED, and says so rather than reporting a decode error"):
    // The distinction matters to whoever is integrating: "you sent nothing" and "what you sent is corrupt" lead to
    // different fixes, and Tapir's own `auth.bearer[String]` would have answered a bodyless 400 for the first.
    assertUnauthenticated(refusalOf(verifier.verify(None)))
    assertUnauthenticated(refusalOf(verifier.verify(Some("   "))))

  test("a token signed with the wrong secret is refused"):
    val forged = Tokens.signed(secret = "a-completely-different-secret-of-sufficient-length")
    assertUnauthenticated(refuse(forged))

  test("a tampered payload is refused — the signature covers it"):
    val token = Tokens.signed()
    val Array(header, _, signature) = token.split('.'): @unchecked
    val swapped = java.util.Base64.getUrlEncoder
      .withoutPadding()
      .encodeToString("""{"sub":"attacker","scope":"events:write"}""".getBytes("UTF-8"))
    assertUnauthenticated(refuse(s"$header.$swapped.$signature"))
    // And the original still verifies, so the assertion above is about the tampering and not about the fixture.
    assert(verifier.verify(Some(token)).isRight)

  test("an expired token is refused"):
    val expired = Tokens.signed(expiresAt = Some(Fixtures.now.minusSeconds(1)))
    assertUnauthenticated(refuse(expired))

  test("a not-yet-valid token is refused"):
    val early = Tokens.signed(notBefore = Some(Fixtures.now.plusSeconds(60)))
    assertUnauthenticated(refuse(early))

  test("leeway widens the expiry window and nothing else"):
    val justExpired = Tokens.signed(expiresAt = Some(Fixtures.now.minusSeconds(10)))
    val tolerant = JwtVerifier
      .from(Tokens.config.copy(leeway = 30.seconds), Tokens.clock)
      .fold(fail(_), identity)
    assert(tolerant.verify(Some(justExpired)).isRight, "30s of leeway should cover a 10s-old expiry")
    val longGone = Tokens.signed(expiresAt = Some(Fixtures.now.minusSeconds(600)))
    val refusal = refusalOf(tolerant.verify(Some(longGone)))
    assert(refusal.detail.toLowerCase.contains("expired"), s"leeway is a skew tolerance, not an amnesty: $refusal")

  test("a token with no subject is refused — a principal with no identity is not one"):
    val anonymous = pdi.jwt.JwtCirce.encode(
      pdi.jwt.JwtClaim(
        content = """{"scope":"events:write"}""",
        expiration = Some(Fixtures.now.plusSeconds(600).getEpochSecond)
      ),
      Tokens.Secret,
      pdi.jwt.JwtAlgorithm.HS256
    )
    assertUnauthenticated(refuse(anonymous))

  test("a verified token without the required scope is FORBIDDEN, not UNAUTHENTICATED"):
    // 401 would send this client into a token-refresh loop that can never succeed. The distinction is the whole
    // reason AuthProblem has two cases.
    val readOnly = Tokens.signed(scopes = Set("events:read"))
    assertForbidden(refuse(readOnly))

  // --- issuer and audience -------------------------------------------------------------------------------------

  test("iss and aud are checked only when the deployment configures them"):
    val strict = JwtVerifier
      .from(Tokens.config.copy(issuer = Some(Tokens.Issuer), audience = Some(Tokens.Audience)), Tokens.clock)
      .fold(fail(_), identity)
    val matching = Tokens.signed(issuer = Some(Tokens.Issuer), audience = Some(Set(Tokens.Audience)))
    assert(strict.verify(Some(matching)).isRight)
    // Both refused tokens carry the configured audience, so the refusal cannot be the audience check's.
    val audience = Some(Set(Tokens.Audience))
    val tokens = List(
      Tokens.signed(audience = audience),
      Tokens.signed(issuer = Some("https://elsewhere.test"), audience = audience)
    )
    tokens.foreach: token =>
      val problem = refusalOf(strict.verify(Some(token)))
      assertUnauthenticated(problem)
      assert(problem.detail.contains("issuer"), problem.detail)
    // The same token sails through the default configuration, which checks neither.
    assert(verifier.verify(Some(Tokens.signed(issuer = Some("https://elsewhere.test")))).isRight)

  test("a configured audience refuses a token for another audience and a token with none"):
    // Checked with the issuer both matched and unconfigured, so the refusal cannot be the issuer check's.
    val issuers = List(Some(Tokens.Issuer), None)
    issuers.foreach: issuer =>
      val strict = JwtVerifier
        .from(Tokens.config.copy(issuer = issuer, audience = Some(Tokens.Audience)), Tokens.clock)
        .fold(fail(_), identity)
      val tokens = List(
        Tokens.signed(issuer = Some(Tokens.Issuer), audience = Some(Set("https://elsewhere.test"))),
        Tokens.signed(issuer = Some(Tokens.Issuer))
      )
      tokens.foreach: token =>
        val problem = refusalOf(strict.verify(Some(token)))
        assertUnauthenticated(problem)
        assert(problem.detail.contains("audience"), problem.detail)

  // --- the algorithm is pinned ---------------------------------------------------------------------------------

  test("the token's own alg header cannot choose the algorithm"):
    // The `alg: none` family. jwt-scala will not even encode an unsigned token through the signing API, so the
    // attack is constructed by hand: a valid header/payload with an empty signature and `alg: none`.
    val header = java.util.Base64.getUrlEncoder
      .withoutPadding()
      .encodeToString("""{"alg":"none","typ":"JWT"}""".getBytes("UTF-8"))
    val payload = java.util.Base64.getUrlEncoder
      .withoutPadding()
      .encodeToString(
        s"""{"sub":"attacker","scope":"events:write","exp":${Fixtures.now.plusSeconds(600).getEpochSecond}}"""
          .getBytes("UTF-8")
      )
    assertUnauthenticated(refuse(s"$header.$payload."))

  test("a bearer that does not split into two or three parts is a 401 that does not echo it"):
    val pasted = "pasted-credential-that-must-not-leave-the-verifier"
    // A trailing dot is dropped by jwt-scala's splitter, so it is still three parts. A fourth segment is the length
    // failure, and that failure's message is the whole bearer.
    val extraDot = s"${Tokens.signed()}.extra"
    List(pasted, extraDot).foreach: bearer =>
      val problem = refuse(bearer)
      assertEquals(problem, AuthProblem.Unauthenticated(JwtVerifier.MalformedCredential))
      assert(!problem.detail.contains(bearer))
      assertEquals(AuthMetrics.classify(problem.detail), Meters.AuthReasons.Malformed)
      ApiModel.authFailure(problem) match
        case Unauthorized(error) =>
          assertEquals(error.code, 401)
          assertEquals(error.status, "UNAUTHENTICATED")
          assertEquals(error.message, JwtVerifier.MalformedCredential)
          assert(!error.message.contains(bearer))
        case other => fail(s"expected 401, got $other")
    val expired = refuse(Tokens.signed(expiresAt = Some(Fixtures.now.minusSeconds(1))))
    assert(expired.detail.toLowerCase.contains("expired"), expired.detail)
    assert(!expired.detail.contains(JwtVerifier.MalformedCredential))

  // --- configuration is validated at construction, not at request time -------------------------------------------

  test("an HMAC algorithm with no secret refuses to build"):
    val problem = JwtVerifier.from(Tokens.config.copy(secret = None)).swap.getOrElse(fail("expected a failure"))
    assert(problem.contains("secret"), problem)

  test("a short HMAC secret refuses to build — it is the weakest part of the system"):
    val problem = JwtVerifier.from(Tokens.config.copy(secret = Some("short"))).swap.getOrElse(fail("expected failure"))
    assert(problem.contains(JwtVerifier.MinimumSecretLength.toString), problem)

  test("an RSA algorithm with no public key refuses to build"):
    val rsa = Tokens.config.copy(algorithm = "RS256", secret = None, publicKey = None)
    assert(JwtVerifier.from(rsa).swap.exists(_.contains("public-key")))

  test("an unparseable public key refuses to build"):
    val rsa = Tokens.config.copy(algorithm = "RS256", secret = None, publicKey = Some("not base64 at all !!!"))
    val problem = JwtVerifier.from(rsa).swap.getOrElse(fail("expected a failure"))
    assert(problem.contains("is not a base64 X.509"), problem)

  test("an unknown algorithm refuses to build and names the ones that work"):
    val problem = JwtVerifier.from(Tokens.config.copy(algorithm = "HS999")).swap.getOrElse(fail("expected a failure"))
    assert(problem.contains("HS256"), problem)

  test("a real RSA key pair verifies end to end"):
    // Proves the PEM path, not just that it parses: a key that loads and then cannot verify anything is the failure
    // mode a parse-only test misses entirely.
    val pair = java.security.KeyPairGenerator.getInstance("RSA")
    pair.initialize(2048)
    val generated = pair.generateKeyPair()
    val pem = java.util.Base64.getEncoder.encodeToString(generated.getPublic.getEncoded)
    val rsaVerifier = JwtVerifier
      .from(Tokens.config.copy(algorithm = "RS256", secret = None, publicKey = Some(pem)), Tokens.clock)
      .fold(fail(_), identity)
    val token = pdi.jwt.JwtCirce.encode(
      pdi.jwt.JwtClaim(
        content = """{"scope":"events:write"}""",
        subject = Some("rsa-producer"),
        expiration = Some(Fixtures.now.plusSeconds(600).getEpochSecond)
      ),
      generated.getPrivate,
      pdi.jwt.JwtAlgorithm.RS256
    )
    assertEquals(rsaVerifier.verify(Some(token)).map(_.subject), Right("rsa-producer"))

  test("PEM armour and escaped newlines are both accepted"):
    // Environment variables cannot hold real newlines portably, so the deployed form of this value is one long line.
    val pair = java.security.KeyPairGenerator.getInstance("RSA")
    pair.initialize(2048)
    val encoded = java.util.Base64.getMimeEncoder.encodeToString(pair.generateKeyPair().getPublic.getEncoded)
    val armoured = s"-----BEGIN PUBLIC KEY-----\n$encoded\n-----END PUBLIC KEY-----"
    assert(JwtVerifier.parsePublicKey(armoured).isRight, "armoured PEM")
    assert(JwtVerifier.parsePublicKey(armoured.replace("\n", "\\n")).isRight, "escaped newlines")

  test("the configuration does not print its own secret"):
    // Every way a config object reaches a log is a toString; this is what stops one starting to leak the key later.
    val rendered = Tokens.config.toString
    assert(!rendered.contains(Tokens.Secret), rendered)
    assert(rendered.contains("HS256"), s"redaction ate the fields that are safe to see: $rendered")

  // --- the disabled path ---------------------------------------------------------------------------------------

  test("a disabled verifier admits everyone — including where a scope is still required"):
    // The behaviour, asserted rather than assumed. It is tempting to believe a deployment that disables
    // authentication while still requiring a scope refuses every request, because the anonymous principal holds no
    // scopes. It does not: `verify` short-circuits on a disabled keying before the scope check ever runs.
    val off = JwtVerifier.from(Tokens.config.copy(enabled = false)).fold(fail(_), identity)
    assert(!off.enabled)
    assertEquals(off.verify(None), Right(JwtVerifier.Anonymous))
    assertEquals(
      off.verify(None, Some(JwtVerifier.PublishScope)),
      Right(JwtVerifier.Anonymous),
      "off means off: a required scope does not re-enable the check"
    )
    // The empty scope set still matters — nothing downstream can mistake this principal for an authorised one if
    // the short-circuit is ever removed.
    assert(!JwtVerifier.Anonymous.hasScope(JwtVerifier.PublishScope))

  test("a disabled verifier needs no key, so a dev deployment is not forced to invent one"):
    val off = Tokens.config.copy(enabled = false, secret = None, algorithm = "nonsense")
    assert(JwtVerifier.from(off).isRight)
