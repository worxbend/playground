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

package com.worxbend.kernel.search

import com.worxbend.kernel.Rfc3339
import java.time.OffsetDateTime
import scala.util.Try

/** The permalink codec (ADR §6.3).
  *
  * A readable, hand-editable query string with an explicit version — deliberately **not** base64 JSON, which is opaque,
  * unbounded and an unversioned format nobody can ever evolve. The shape is
  * `?v=1&from=…&type=…&device=…&tag=…&severity=>=warn&data.temperature=>21&q=…`.
  *
  * Two asymmetries are intentional:
  *
  *   - **Decoding is total.** Every failure becomes a [[FilterError]] positioned on the parameter that caused it, so a
  *     mangled link renders a filter bar with one field flagged instead of a 500 — and, more importantly, never renders
  *     unflagged results the URL did not ask for.
  *   - **Encoding is partial.** The query string expresses a flat conjunction of leaves; `Or` and `Not` have no
  *     readable flat spelling and get a [[FilterError.NotPermalinkable]] instead of a lossy approximation. ADR §6.3
  *     routes those, and anything over ~1.5 KB, to a content-hashed saved search (`?s=…`) instead.
  *
  * Parameter order is the AST's canonical branch order, so the same filter always produces the same string — which is
  * what makes that content hash a stable key.
  *
  * ==Why payload and extension filters are spelled as key prefixes==
  *
  * The two open-ended dimensions — any path under `data`, any CloudEvents extension attribute — are the only ones whose
  * *parameter name* is chosen by the user rather than fixed by the grammar:
  *
  * {{{
  * data.sensor.temperature=>21     PayloadCmp(sensor.temperature, Gt, 21)
  * ext.tenantid=acme               ExtensionEq(tenantid, "acme")
  * }}}
  *
  * The alternative considered and rejected was a fixed, repeatable key with the whole predicate in the value —
  * `payload=sensor.temperature>21`, `ext=tenantid:acme`. It has one real advantage: a plain HTML form can post it from
  * a single `<input name="payload">`, whereas a prefixed key needs a name the browser cannot compose without
  * JavaScript. It was rejected anyway, for three reasons that outlast that convenience.
  *
  *   - **Two escaping problems instead of none.** With the value carrying `path`, `op` and `number`, the codec has to
  *     find the operator inside a string that may legitimately contain `>` or `:` (an extension value routinely does —
  *     `traceparent` is colon-delimited). The prefixed form puts the delimiter in the query string's own `=`, which is
  *     already unambiguous because [[PercentCodec]] escapes every `=` inside a key or a value.
  *   - **Editing stays a URL edit.** Every other filter family in this grammar is `key=value`, and the UI's whole
  *     navigation model is "change one parameter" — `Query.remove(pairs, key, value)` removes a chip, a facet click
  *     toggles a pair. A predicate hidden inside a value would need its own parser in the presentation layer just to
  *     take one predicate off.
  *   - **It reads.** `?data.temperature=>21&ext.tenantid=acme` is legible in a chat message and correctable in a
  *     browser bar, which is the requirement the whole "not base64 JSON" decision exists to serve.
  *
  * The lost form-friendliness costs nothing here: neither dimension has a visible input in the filter bar (nor do
  * `type`, `device`, `room`, `person` or `tag`), they travel through a submit as hidden fields, and they are added and
  * removed through links.
  *
  * `data.` deliberately shares its prefix with the bare `data=` containment key, because they are the same dimension
  * asked two ways; `data` alone can never be mistaken for a path, since [[JsonPath]] requires at least one segment.
  */
object FilterQuery:

  /** Bumped only for a breaking change to the grammar; decoding an unknown version fails loudly rather than
    * misinterpreting parameters that happen to share a name.
    */
  val Version: String = "1"

  /** The parameter names of the permalink grammar, published so that a web tier binding inputs to them, or a repository
    * naming the link a slice implies, refers to the grammar instead of re-typing it. These strings are the wire format
    * of every bookmarked URL: renaming one breaks those links, so a change here is a [[FilterQuery.Version]] bump, not
    * a refactor.
    */
  object Keys:
    /** The parameter carrying the grammar version; its value is [[FilterQuery.Version]]. */
    val Version: String = "v"
    val Type: String = "type"
    val Source: String = "source"
    val Device: String = "device"
    val Room: String = "room"
    val Person: String = "person"
    val Tag: String = "tag"
    val From: String = "from"
    val Until: String = "until"
    val Severity: String = "severity"
    val Data: String = "data"
    val Text: String = "q"

    /** The two open-ended families, whose parameter names the user chooses: `data.<path>=<op><number>` and
      * `ext.<name>=<value>`.
      */
    val PathPrefix: String = "data."
    val ExtensionPrefix: String = "ext."

    /** How a severity value spells "at least"; emitted always, optional on input. */
    val AtLeast: String = ">="

  private val TypeKey = Keys.Type
  private val SourceKey = Keys.Source
  private val DeviceKey = Keys.Device
  private val RoomKey = Keys.Room
  private val PersonKey = Keys.Person
  private val TagKey = Keys.Tag
  private val FromKey = Keys.From
  private val UntilKey = Keys.Until
  private val SeverityKey = Keys.Severity
  private val DataKey = Keys.Data
  private val TextKey = Keys.Text
  private val VersionKey = Keys.Version

  private val PathPrefix = Keys.PathPrefix
  private val ExtensionPrefix = Keys.ExtensionPrefix

  /** Parameters that carry at most one value; a repeat is an error rather than a silent last-wins. */
  private val SingleValued: Set[String] =
    Set(VersionKey, FromKey, UntilKey, SeverityKey, DataKey, TextKey)

  private val Known: Set[String] =
    SingleValued ++ Set(TypeKey, SourceKey, DeviceKey, RoomKey, PersonKey, TagKey)

  /** A severity floor as a permalink value spells it. One owner for the grammar, so the codec, a dropdown and a facet
    * panel cannot drift into two spellings of one filter, which would leave a facet unable to recognise its own link.
    */
  def severityParam(level: Severity): String = s"${Keys.AtLeast}${level.label}"

  /** A severity value as [[decode]] reads it: the `>=` prefix is optional and whitespace after it ignored. Shared for
    * the same reason as [[severityParam]]: a web tier that re-typed this parse disagreed with the codec.
    */
  def parseSeverityParam(raw: String): Either[String, Severity] = Severity.parse(raw.stripPrefix(Keys.AtLeast).trim)

  /** Renders a filter as a permalink query string, without the leading `?`. */
  def encode(filter: Option[Filter]): Either[FilterError, String] =
    val leaves = filter.fold(Vector.empty[Filter])(Filter.leaves).sortBy(Filter.sortKey)
    val collected =
      leaves.foldLeft[Either[FilterError, Vector[(Filter, Vector[(String, String)])]]](Right(Vector.empty)):
        (acc, leaf) => acc.flatMap(collected => paramsOf(leaf).map(params => collected :+ (leaf -> params)))
    for
      perLeaf <- collected
      _ <- oneLeafPerSlot(perLeaf)
    yield ((VersionKey -> Version) +: perLeaf.flatMap((_, params) => params))
      .map((key, value) => s"${PercentCodec.encode(key)}=${PercentCodec.encode(value)}")
      .mkString("&")

  /** The permalink slot a leaf occupies, or `None` for a leaf whose slot may legitimately hold several.
    *
    * A query string has one slot per filter family, and [[decode]] folds everything it finds in a slot into a single
    * leaf. `PayloadCmp` is the one family where that fold is faithful — `data.t=>18&data.t=<24` decodes to the two
    * leaves it was written from, which is how the grammar spells a range — so it has no slot and never clashes.
    * `ExtensionEq`'s slot is per name, since two names are an ordinary conjunction and only a repeated name collides.
    */
  private def slotOf(leaf: Filter): Option[String] = leaf match
    case Filter.PayloadCmp(_, _, _)  => None
    case Filter.ExtensionEq(name, _) => Some(s"$ExtensionPrefix$name")
    case leaf @ (Filter.Occurred(_, _) | Filter.TypeIn(_) | Filter.SourceIn(_) | Filter.DeviceIn(_) |
        Filter.RoomIn(_) | Filter.PersonIn(_) | Filter.SeverityAtLeast(_) | Filter.TagsAll(_) |
        Filter.PayloadContains(_) | Filter.FullText(_)) =>
      Some(leaf.ordinal.toString)
    // Unreachable from encode: paramsOf refuses the connectives before oneLeafPerSlot asks for a slot.
    case Filter.And(_) | Filter.Or(_) | Filter.Not(_) => None

  /** Rejects a conjunction that wants to put two leaves in one slot.
    *
    * **Without this, [[encode]] silently widened the filter.** `And(TypeIn(a), TypeIn(b))` — an intersection, and one
    * `Filter.and` builds without complaint — rendered as `type=a&type=b`, which [[decode]] reads as the *union*
    * `TypeIn(a, b)`. The link then showed results the filter it was made from excludes, which is precisely the failure
    * this codec's totality rules exist to prevent. The single-valued slots failed differently and just as badly:
    * `And(SeverityAtLeast(Warn), SeverityAtLeast(Error))` produced `severity=…&severity=…`, a link [[decode]] rejects
    * as [[FilterError.Repeated]] — an unopenable permalink.
    *
    * Reporting it as [[FilterError.NotPermalinkable]] puts it on the path ADR §6.3 already defines for `Or` and `Not`:
    * a content-hashed saved search, which stores the AST and does not have to flatten it.
    */
  private def oneLeafPerSlot(perLeaf: Vector[(Filter, Vector[(String, String)])]): Either[FilterError, Unit] =
    val clashes = perLeaf
      .flatMap((leaf, params) => slotOf(leaf).map(slot => slot -> params.map((key, _) => key).distinct))
      .groupMap((slot, _) => slot)((_, keys) => keys)
      .collect { case (_, occupants) if occupants.sizeIs > 1 => occupants.head.mkString("/") }
      .toVector
      .sorted
    if clashes.isEmpty then Right(())
    else
      Left(
        FilterError.NotPermalinkable(
          s"a query string holds one filter per parameter, and ${clashes.mkString(", ")} is asked for twice"
        )
      )

  /** Parses a permalink. Accepts a leading `?`. `Right(None)` means "a valid link with no filters" — the landing page —
    * which is a different answer from an error and the UI treats it differently.
    *
    * **A present-but-empty parameter is absent, not invalid.** `?v=1&q=kitchen&from=&severity=` is not a malformed
    * link: it is what a browser sends when a `<form method="get">` is submitted, because a form serialises every named
    * control it has and spells "the user left this one alone" as the empty string. Reading `from=` as a timestamp that
    * failed to parse turned every search launched from a filter bar into a 400 with problems the user could not act on
    * — the boxes they were being told to fix were already empty. Answering it here rather than in the form is not a
    * preference: only a `disabled` control is left out of a submit, so a bar that must work with JavaScript off cannot
    * omit its empty fields.
    *
    * It also costs nothing, which is what makes it a definition rather than a concession: **no leaf in this grammar
    * accepts the empty string.** [[ExtValue]], [[UserText]], [[JsonPath]], [[NumLit]], [[Tag]], [[Values]],
    * [[JsonLit]], `Rfc3339.parse` and [[Severity.parse]] each reject it — [[ExtValue]]'s own comment gives the reason
    * in full — so an empty value cannot express a filter, and dropping one cannot drop a constraint. This is not the
    * silently-widened result set ADR §6.3 forbids; there was no narrowing to lose.
    *
    * Whitespace is deliberately *not* folded in with it. `from=%20` is a value someone typed and got wrong, and it
    * still gets its error: only the empty string is a form saying nothing.
    *
    * **The drop is scoped to the value, never to the key.** "No leaf accepts the empty string" justifies ignoring what
    * an empty parameter *says*; it justifies nothing about whether the parameter should be here at all. `?v=1&sevrity=`
    * is a typo, and a typo whose value happens to be empty is still a typo — so [[FilterError.UnknownParameter]] is
    * decided over every well-formed pair, before emptiness is considered. Folding the two together would have made a
    * misspelled filter vanish in silence and hand back a *wider* result set that looks exactly like a correct one: the
    * precise failure ADR §6.3 forbids, reintroduced by the fix that was meant to honour it.
    */
  def decode(queryString: String): Either[Vector[FilterError], Option[Filter]] =
    val fragments = queryString.stripPrefix("?").split('&').iterator.filter(_.nonEmpty).toVector
    val split = fragments.map(splitPair)
    val malformed = split.collect { case Left(error) => error }
    val wellFormed = split.collect { case Right(pair) => pair }
    val pairs = wellFormed.filterNot((_, value) => value.isEmpty)
    val (leafErrors, leaves) = buildLeaves(pairs)
    val errors = malformed ++ unknownKeys(wellFormed) ++ versionErrors(pairs) ++ leafErrors
    if errors.nonEmpty then Left(errors)
    else if leaves.isEmpty then Right(None)
    else Filter.and(leaves).left.map(reason => Vector(FilterError.NotPermalinkable(reason))).map(Some.apply)

  private def paramsOf(leaf: Filter): Either[FilterError, Vector[(String, String)]] = leaf match
    case Filter.And(_) | Filter.Or(_) | Filter.Not(_) =>
      Left(FilterError.NotPermalinkable("only a flat conjunction of leaves has a query-string form"))
    case Filter.Occurred(from, until) =>
      Right(
        from.map(t => FromKey -> Rfc3339.render(t)).toVector ++
          until.map(t => UntilKey -> Rfc3339.render(t)).toVector
      )
    case Filter.TypeIn(vs)               => Right(vs.map(v => TypeKey -> v))
    case Filter.SourceIn(vs)             => Right(vs.map(v => SourceKey -> v))
    case Filter.DeviceIn(vs)             => Right(vs.map(v => DeviceKey -> v))
    case Filter.RoomIn(vs)               => Right(vs.map(v => RoomKey -> v))
    case Filter.PersonIn(vs)             => Right(vs.map(v => PersonKey -> v))
    case Filter.SeverityAtLeast(l)       => Right(Vector(SeverityKey -> severityParam(l)))
    case Filter.TagsAll(vs)              => Right(vs.map(v => TagKey -> (v: String)))
    case Filter.PayloadContains(js)      => Right(Vector(DataKey -> js.noSpaces))
    case Filter.PayloadCmp(p, op, value) =>
      // `toPlainString`, never `BigDecimal#toString`: the latter switches to scientific notation past a certain
      // scale, so `1E+10` would appear in a link nobody typed that way, and `+` percent-encodes to `%2B` — three
      // characters of noise in the one place this grammar promises legibility. `NumLit` bounds the plain form's
      // length, which is what makes rendering it unconditionally safe.
      Right(Vector(s"$PathPrefix${p.render}" -> s"${op.symbol}${value.bigDecimal.toPlainString}"))
    case Filter.ExtensionEq(name, value) => Right(Vector(s"$ExtensionPrefix$name" -> (value: String)))
    case Filter.FullText(text)           => Right(Vector(TextKey -> (text: String)))

  private def splitPair(fragment: String): Either[FilterError, (String, String)] =
    val separator = fragment.indexOf('=')
    val (rawKey, rawValue) =
      if separator < 0 then (fragment, "") else (fragment.take(separator), fragment.drop(separator + 1))
    for
      key <- PercentCodec.decode(rawKey).left.map(reason => FilterError.Malformed(fragment, reason))
      value <- PercentCodec.decode(rawValue).left.map(reason => FilterError.Malformed(fragment, reason))
    yield (key, value)

  private def versionErrors(pairs: Vector[(String, String)]): Vector[FilterError] =
    pairs.collectFirst { case (VersionKey, value) => value } match
      case None          => Vector(FilterError.MissingVersion)
      case Some(Version) => Vector.empty
      case Some(other)   => Vector(FilterError.UnsupportedVersion(other))

  private def buildLeaves(pairs: Vector[(String, String)]): (Vector[FilterError], Vector[Filter]) =
    val byKey: Map[String, Vector[String]] = pairs.groupMap((key, _) => key)((_, value) => value)

    def one(key: String): Option[String] = byKey.get(key).flatMap(_.headOption)
    def all(key: String): Vector[String] = byKey.getOrElse(key, Vector.empty)

    def valuesLeaf(key: String, make: Iterable[String] => Either[String, Filter]): Vector[Result] =
      val values = all(key)
      if values.isEmpty then Vector.empty else Vector(make(values).left.map(FilterError.Invalid(key, _)))

    def prefixedLeaves(prefix: String)(make: (String, String) => Either[String, Filter]): Vector[Result] =
      byKey.iterator
        .filter((key, _) => key.startsWith(prefix))
        .toVector
        .sortBy((key, _) => key)
        .flatMap: (key, values) =>
          values.map(value => make(key.drop(prefix.length), value).left.map(FilterError.Invalid(key, _)))

    // A repeated `ext.<name>` is reported for a reason the fixed single-valued keys do not share: the grammar has
    // only equality on an extension, so two values for one name conjoin into a predicate no row can satisfy. Building
    // it would hand back an empty page that looks like "nothing matched" rather than "this link contradicts itself".
    // A repeated `data.<path>` is *not* an error — `data.t=>18&data.t=<24` is how the grammar spells a range.
    val repeated =
      byKey.iterator
        .collect {
          case (key, values) if (SingleValued(key) || key.startsWith(ExtensionPrefix)) && values.sizeIs > 1 => key
        }
        .toVector
        .sorted
        .map(FilterError.Repeated.apply)

    val results: Vector[Result] =
      occurredLeaf(one(FromKey), one(UntilKey)) ++
        valuesLeaf(TypeKey, Filter.typeIn) ++
        valuesLeaf(SourceKey, Filter.sourceIn) ++
        valuesLeaf(DeviceKey, Filter.deviceIn) ++
        valuesLeaf(RoomKey, Filter.roomIn) ++
        valuesLeaf(PersonKey, Filter.personIn) ++
        one(SeverityKey).toVector.map(severityLeaf) ++
        valuesLeaf(TagKey, Filter.tagsAll) ++
        one(DataKey).toVector.map(containsLeaf) ++
        prefixedLeaves(PathPrefix)(payloadCmpLeaf) ++
        prefixedLeaves(ExtensionPrefix)(Filter.extensionEq) ++
        one(TextKey).toVector.map(textLeaf)

    val errors = repeated ++ results.collect { case Left(error) => error }
    (errors, results.collect { case Right(filter) => filter })

  /** Names this grammar does not recognise, over the pairs as they arrived.
    *
    * Separate from [[buildLeaves]], and given the *unfiltered* pairs, because a key is unknown whether or not it
    * carries a value — see [[decode]]. Every other check here reads a value, so it only ever sees the populated set.
    */
  private def unknownKeys(pairs: Vector[(String, String)]): Vector[FilterError] =
    pairs
      .map((key, _) => key)
      .distinct
      .filterNot(key => Known(key) || key.startsWith(PathPrefix) || key.startsWith(ExtensionPrefix))
      .sorted
      .map(FilterError.UnknownParameter.apply)

  private type Result = Either[FilterError, Filter]

  private def occurredLeaf(from: Option[String], until: Option[String]): Vector[Result] =
    (parseTime(FromKey, from), parseTime(UntilKey, until)) match
      case (Right(None), Right(None)) => Vector.empty
      case (Left(a), Left(b))         => Vector(Left(a), Left(b))
      case (Left(a), _)               => Vector(Left(a))
      case (_, Left(b))               => Vector(Left(b))
      case (Right(f), Right(u))       =>
        Vector(Filter.occurred(f, u).left.map(FilterError.Invalid(FromKey, _)))

  private def parseTime(key: String, raw: Option[String]): Either[FilterError, Option[OffsetDateTime]] =
    raw match
      case None       => Right(None)
      case Some(text) =>
        Rfc3339.parse(text).left.map(reason => FilterError.Invalid(key, reason)).map(Some.apply)

  /** `>=warn` is the spelling ADR §6.3 shows; a bare `warn` is accepted because it is what a human types and
    * `SeverityAtLeast` is the only severity predicate in the grammar, so there is nothing to be ambiguous about.
    */
  private def severityLeaf(raw: String): Result =
    parseSeverityParam(raw).map(Filter.severityAtLeast).left.map(FilterError.Invalid(SeverityKey, _))

  private def containsLeaf(raw: String): Result =
    JsonLit.parse(raw).map(Filter.PayloadContains.apply).left.map(FilterError.Invalid(DataKey, _))

  private def textLeaf(raw: String): Result =
    Filter.fullText(raw).left.map(FilterError.Invalid(TextKey, _))

  private def payloadCmpLeaf(path: String, raw: String): Either[String, Filter] =
    val symbol = raw.takeWhile(c => "<>=!".contains(c))
    val number = raw.drop(symbol.length).trim
    for
      op <- (if symbol.isEmpty then Some(NumOp.Eq) else NumOp.parse(symbol))
        .toRight(s"'$symbol' is not a comparison operator")
      value <- Try(BigDecimal(number)).toEither.left.map(_ => s"'$number' is not a number")
      leaf <- Filter.payloadCmp(path, op, value)
    yield leaf
