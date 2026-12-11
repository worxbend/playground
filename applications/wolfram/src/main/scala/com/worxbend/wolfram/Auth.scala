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

import java.security.KeyFactory
import java.security.PublicKey
import java.security.spec.X509EncodedKeySpec
import java.time.Clock
import java.util.Base64
import java.util.Locale
import pdi.jwt.JwtAlgorithm
import pdi.jwt.JwtCirce
import pdi.jwt.JwtClaim
import pdi.jwt.JwtOptions
import pdi.jwt.algorithms.JwtAsymmetricAlgorithm
import pdi.jwt.algorithms.JwtHmacAlgorithm
import pdi.jwt.exceptions.JwtLengthException
import scala.concurrent.duration.FiniteDuration
import scala.util.Failure
import scala.util.Success
import scala.util.Try
import scala.util.control.NonFatal

/** Who made the request, once the token has been verified.
  *
  * Deliberately small. Everything on it was *proved* by the signature check — the subject, the scopes and the issuer
  * are copied out of a claim set that the verifier has already refused to return if the signature, `exp`, `nbf`, `iss`
  * or `aud` were wrong. Nothing downstream re-checks, and nothing downstream can, because the raw token does not travel
  * past [[JwtVerifier]]: a `Principal` in scope *is* the authorisation decision.
  */
final case class Principal(subject: String, scopes: Set[String], issuer: Option[String]):

  def hasScope(scope: String): Boolean = scopes.contains(scope)

/** Why a request was refused before it reached the ingestion service.
  *
  * Two cases and not one, because they mean different things to a client and map to different status codes: 401 says "I
  * do not know who you are, try again with a credential", 403 says "I know exactly who you are and the answer is still
  * no". Collapsing them sends a client with an expired token into a permissions investigation and a client missing a
  * scope into a token-refresh loop, and neither ever succeeds.
  */
enum AuthProblem(val detail: String):

  /** No credential, a malformed one, a bad signature, or a failed `exp`/`nbf`/`iss`/`aud` check. */
  case Unauthenticated(cause: String) extends AuthProblem(cause)

  /** A valid token whose holder lacks the scope this operation requires. */
  case Forbidden(cause: String) extends AuthProblem(cause)

/** How this deployment verifies bearer tokens.
  *
  * **`enabled` defaults to true and there is no key default.** A security layer whose default state is "off" is one
  * that ships off, because nothing fails when it is: the tests pass, the smoke test passes, and the first evidence is
  * an unauthenticated write in production. So the only way to run without authentication is to say `AUTH_ENABLED=false`
  * out loud, and the only way to run *with* it is to supply a key — a service configured for verification but given
  * nothing to verify against refuses to boot rather than accepting everything.
  *
  * @param algorithm
  *   one of `HS256`/`HS384`/`HS512` (symmetric, needs `secret`) or `RS256`/`RS384`/`RS512` (asymmetric, needs
  *   `public-key`). The algorithm is pinned by configuration and the token's own `alg` header is checked against it,
  *   never trusted: accepting the header's choice is the `alg: none` family of attacks, and the RSA-key-as-HMAC-secret
  *   confusion that follows from letting a caller switch a public key into a symmetric role.
  * @param issuer
  *   when set, `iss` must equal it exactly.
  * @param audience
  *   when set, `aud` must contain it.
  * @param requiredScope
  *   when set, the `scope` claim must contain it. A space-delimited `scope` string is the OAuth 2 convention (RFC 8693
  *   §4.2); a JSON array is also accepted because half the issuers in the world emit one.
  * @param leeway
  *   tolerance applied to `exp` and `nbf`, for clock skew between the issuer and this host. Small on purpose: this is
  *   the window in which a revoked token still works.
  */
final case class AuthConfig(
  enabled: Boolean,
  algorithm: String,
  secret: Option[String],
  publicKey: Option[String],
  issuer: Option[String],
  audience: Option[String],
  requiredScope: Option[String],
  leeway: FiniteDuration
):

  /** Redacted, because the derived one is not.
    *
    * A `case class` holding a credential gets a `toString` that prints it, and every way a configuration object reaches
    * a log is a `toString`: an `s"…$config…"` in a debug line, a munit assertion message in CI output, an exception
    * built from a value. None of those exist today and the point is that none of them can start the leak later.
    * `AuthSuite` asserts the secret is absent from the rendering.
    */
  override def toString: String =
    s"AuthConfig(enabled=$enabled, algorithm=$algorithm, secret=${redact(secret)}, " +
      s"publicKey=${redact(publicKey)}, issuer=$issuer, audience=$audience, " +
      s"requiredScope=$requiredScope, leeway=$leeway)"

  private def redact(value: Option[String]): String = value.fold("<unset>")(_ => "<redacted>")

/** Verifies bearer tokens, or verifies nothing and says so.
  *
  * **Constructed through [[JwtVerifier.from]], which returns an `Either`.** Every way a verifier can be misconfigured —
  * an unknown algorithm, an HMAC algorithm with no secret, an RSA algorithm with an unparseable key — is a boot failure
  * with a sentence naming the field, not a runtime 500 on the first authenticated request. That is the same discipline
  * the rest of this service applies to its Kafka and time configuration.
  */
final class JwtVerifier private (
  config: AuthConfig,
  keying: JwtVerifier.Keying,
  clock: Clock
):

  private val options: JwtOptions =
    JwtOptions(leeway = config.leeway.toSeconds)

  private val jwt: JwtCirce = JwtCirce(clock)

  /** Whether this verifier checks tokens at all. The keying is the one place that knows, so callers ask here rather
    * than comparing a result against [[JwtVerifier.Anonymous]].
    */
  def enabled: Boolean = keying != JwtVerifier.Keying.Disabled

  /** Verifies a bearer token and, on success, the scope the operation requires.
    *
    * `None` for the token is the *missing credential* case and is answered with 401 rather than with a decode error,
    * because "you sent no Authorization header" and "your token is corrupt" are different things to be told.
    */
  def verify(
    token: Option[String],
    requiredScope: Option[String] = config.requiredScope
  ): Either[AuthProblem, Principal] =
    keying match
      case JwtVerifier.Keying.Disabled                 => Right(JwtVerifier.Anonymous)
      case JwtVerifier.Keying.Hmac(algorithms, secret) =>
        authenticate(token, requiredScope)(jwt.decode(_, secret, algorithms, options))
      case JwtVerifier.Keying.Asymmetric(algorithms, key) =>
        authenticate(token, requiredScope)(jwt.decode(_, key, algorithms, options))

  private def authenticate(token: Option[String], requiredScope: Option[String])(
    decodeWithKey: String => Try[JwtClaim]
  ): Either[AuthProblem, Principal] =
    token.map(_.trim).filter(_.nonEmpty) match
      case None         => Left(AuthProblem.Unauthenticated("no bearer token"))
      case Some(bearer) =>
        decode(decodeWithKey(bearer)).flatMap(claim => check(claim).flatMap(authorise(_, requiredScope)))

  private def decode(attempt: Try[JwtClaim]): Either[AuthProblem, JwtClaim] =
    attempt match
      case Success(claim) => Right(claim)
      case Failure(error) =>
        // jwt-scala names the check that failed ("The token is expired") and not the key, so those messages stay the
        // client's clue. JwtLengthException is the one that interpolates the raw bearer; that string is the 401 body.
        val detail = error match
          case _: JwtLengthException => JwtVerifier.MalformedCredential
          case other                 => Option(other.getMessage).getOrElse(other.getClass.getSimpleName)
        Left(AuthProblem.Unauthenticated(detail))

  /** The claims a signature does not cover: who issued it, who it was for, and who it is about. */
  private def check(claim: JwtClaim): Either[AuthProblem, Principal] =
    val issuerOk = config.issuer.forall(expected => claim.issuer.contains(expected))
    val audienceOk = config.audience.forall(expected => claim.audience.exists(_.contains(expected)))
    if !issuerOk then Left(AuthProblem.Unauthenticated(s"issuer is not ${config.issuer.getOrElse("")}"))
    else if !audienceOk then
      Left(AuthProblem.Unauthenticated(s"audience does not include ${config.audience.getOrElse("")}"))
    else
      claim.subject.map(_.trim).filter(_.nonEmpty) match
        case None          => Left(AuthProblem.Unauthenticated("the token carries no subject"))
        case Some(subject) => Right(Principal(subject, JwtVerifier.scopesOf(claim), claim.issuer))

  private def authorise(principal: Principal, requiredScope: Option[String]): Either[AuthProblem, Principal] =
    requiredScope match
      case Some(scope) if !principal.hasScope(scope) =>
        Left(AuthProblem.Forbidden(s"the token does not carry the '$scope' scope"))
      case _ => Right(principal)

object JwtVerifier:

  /** The principal a disabled verifier reports.
    *
    * Not `Option[Principal]`: making the *absence* of authentication representable in the type would push a `match`
    * onto every call site, and every one of them would take the same branch. A named anonymous principal says the same
    * thing and cannot be forgotten.
    *
    * **`AUTH_ENABLED=false` means open, and the scope check does not save you.** An earlier version of this comment
    * claimed the opposite — that a deployment which disabled authentication while still requiring a scope would refuse
    * every request, because this principal holds none. That was false: [[JwtVerifier.verify]] returns
    * `Right(Anonymous)` for `Keying.Disabled` *before* the scope check runs, so a disabled verifier admits everything.
    * The behaviour is the right one — "off" should mean off, not a confusing 403 — but the comment described a safety
    * property the code does not have, which is the kind of claim a reviewer trusts instead of reading the flow. It was
    * found when the same sentence was copied into cobalt's verifier and cobalt's test suite failed on it.
    *
    * The empty scope set is still worth having: nothing downstream can mistake this principal for an authorised one if
    * the short-circuit above is ever removed.
    */
  val Anonymous: Principal = Principal("anonymous", Set.empty, None)

  /** The scope this API requires to publish. A constant because it appears in the config default, the OpenAPI security
    * description and the tests, and a typo in any one of them is a 403 nobody can explain.
    */
  val PublishScope: String = "events:write"

  /** The 401 sentence when a bearer does not split into two or three dot-separated parts.
    *
    * jwt-scala's `JwtLengthException` interpolates the raw credential. Replacing it here keeps that text out of the
    * response body. Other verifier messages still pass through.
    */
  val MalformedCredential: String = "the credential is malformed"

  /** The algorithm family and the key it verifies with, as one value.
    *
    * One ADT rather than two parallel `Either`s, so an HMAC algorithm paired with an RSA key — the key-confusion
    * mistake the pinned algorithm exists to prevent — cannot be constructed, not merely not constructed by `from`.
    */
  private enum Keying:
    case Hmac(algorithms: Seq[JwtHmacAlgorithm], secret: String)
    case Asymmetric(algorithms: Seq[JwtAsymmetricAlgorithm], key: PublicKey)
    case Disabled

    // The derived `toString` of `Hmac` prints the secret; same reasoning as `AuthConfig.toString`. An enum case cannot
    // carry a body, so the override lives here, and a concrete `toString` inherited from the enum suppresses the
    // derived one.
    override def toString: String = this match
      case Hmac(algorithms, _)         => s"Hmac($algorithms, <redacted>)"
      case Asymmetric(algorithms, key) => s"Asymmetric($algorithms, $key)"
      case Disabled                    => "Disabled"

  private val hmac: Map[String, JwtHmacAlgorithm] =
    Map("HS256" -> JwtAlgorithm.HS256, "HS384" -> JwtAlgorithm.HS384, "HS512" -> JwtAlgorithm.HS512)

  private val asymmetric: Map[String, JwtAsymmetricAlgorithm] =
    Map("RS256" -> JwtAlgorithm.RS256, "RS384" -> JwtAlgorithm.RS384, "RS512" -> JwtAlgorithm.RS512)

  /** The algorithm names this service accepts, for the error message and for a test to assert against. */
  def supportedAlgorithms: Set[String] = hmac.keySet ++ asymmetric.keySet

  /** Builds a verifier, or explains what is wrong with the configuration.
    *
    * @param clock
    *   injected so a test can place a token's `exp` on either side of "now" deterministically. A verifier that reads
    *   the wall clock cannot be tested for expiry without sleeping.
    */
  def from(config: AuthConfig, clock: Clock = Clock.systemUTC()): Either[String, JwtVerifier] =
    if !config.enabled then Right(new JwtVerifier(config, Keying.Disabled, clock))
    else
      val name = config.algorithm.trim.toUpperCase(Locale.ROOT)
      (hmac.get(name), asymmetric.get(name)) match
        case (Some(algorithm), _) =>
          config.secret.map(_.trim).filter(_.nonEmpty) match
            case None => Left(s"auth.algorithm is $name but auth.secret is empty; set AUTH_SECRET or disable auth")
            case Some(secret) if secret.length < MinimumSecretLength =>
              // A short HMAC secret is a brute-forceable one, and this is the last moment anybody looks at it.
              Left(s"auth.secret is ${secret.length} characters; $name needs at least $MinimumSecretLength")
            case Some(secret) => Right(new JwtVerifier(config, Keying.Hmac(Seq(algorithm), secret), clock))
        case (_, Some(algorithm)) =>
          config.publicKey.map(_.trim).filter(_.nonEmpty) match
            case None      => Left(s"auth.algorithm is $name but auth.public-key is empty; set AUTH_PUBLIC_KEY")
            case Some(pem) =>
              parsePublicKey(pem).map(key => new JwtVerifier(config, Keying.Asymmetric(Seq(algorithm), key), clock))
        case _ =>
          Left(s"auth.algorithm '$name' is not one of ${supportedAlgorithms.toList.sorted.mkString(", ")}")

  /** 32 bytes of entropy is the floor for HS256; below it the signature is the weakest part of the system. */
  val MinimumSecretLength: Int = 32

  /** Reads an X.509 `SubjectPublicKeyInfo` PEM, with or without its armour and with any line wrapping.
    *
    * Environment variables cannot hold newlines portably, so the deployed form of this value is usually one long line —
    * `\\n` sequences and stripped armour are both accepted for that reason, and neither changes the bytes.
    */
  def parsePublicKey(pem: String): Either[String, PublicKey] =
    try
      val body = pem
        .replace("\\n", "\n")
        .linesIterator
        .map(_.trim)
        .filterNot(line => line.startsWith("-----") || line.isEmpty)
        .mkString
      val bytes = Base64.getDecoder.decode(body)
      Right(KeyFactory.getInstance("RSA").generatePublic(X509EncodedKeySpec(bytes)))
    catch
      case NonFatal(error) =>
        Left(s"auth.public-key is not a base64 X.509 RSA public key: ${Option(error.getMessage).getOrElse("")}")

  /** Extracts scopes from either shape an issuer might use.
    *
    * OAuth 2 says `scope` is one space-delimited string, and most issuers comply; a sizeable minority emit a JSON
    * array, and Keycloak emits both under different names. Accepting the two shapes here costs six lines and removes an
    * entire class of "the token is valid but the scope is empty" support question.
    */
  def scopesOf(claim: JwtClaim): Set[String] =
    io.circe.parser.parse(claim.content).toOption.fold(Set.empty[String]): json =>
      val cursor = json.hcursor
      val delimited = cursor.get[String]("scope").toOption.toSet.flatMap(_.split("\\s+").toSet)
      val array = cursor.get[List[String]]("scope").toOption.getOrElse(Nil).toSet
      val scp = cursor.get[List[String]]("scp").toOption.getOrElse(Nil).toSet
      (delimited ++ array ++ scp).filter(_.nonEmpty)
