// Finds which imported names a TypeScript file exports, for layers.mjs. It reads the text into
// words and signs, and those into the statements at the top of the file. It works out no types:
// the spec, aspec/architecture/grand-architecture.md, says what it therefore can't see.

const token = new RegExp(
  [
    String.raw`(?<space>\s+|//[^\n]*|/\*[^]*?\*/)`,
    String.raw`(?<string>"(?:[^"\\\n]|\\[^])*"|'(?:[^'\\\n]|\\[^])*')`,
    String.raw`(?<word>[#@]?[\p{ID_Start}$_][\p{ID_Continue}$]*|\d[\w.]*)`,
    String.raw`(?<sign>=>|\?\.(?!\d)|\.\.\.|&&|\|\||\?\?|[=!]==?|<=|[^])`,
  ].join("|"),
  "uy",
);
const regex = /\/(?:[^\\/[\n]|\\.|\[(?:[^\]\\\n]|\\.)*\])+\/\w*/y;

// Words that something has to follow, so a line can't end a statement there.
const open = new Set(
  "export default declare abstract async await type interface class enum namespace const let var import from as satisfies extends implements keyof typeof readonly infer unique is new return in of instanceof void delete throw case else do yield".split(" "),
);
// Words that carry a statement on, after a line or a closing brace.
const more = new Set("as satisfies extends implements from in instanceof is of else catch finally while".split(" "));
const closing = { "(": ")", "[": "]", "{": "}" };

/** The tokens of code. One that opens a bracket has in `end` where the one that closes it is. */
function tokensOf(code) {
  const tokens = [];
  const brackets = [];
  let line = false; // whether a line ended before this token
  for (let at = 0; at < code.length; ) {
    const last = tokens.at(-1);
    let kind;
    let text;
    regex.lastIndex = at;
    const operand = last && (last.kind === "string" || (last.kind === "word" && !open.has(last.text)) || /^[)\]}]$/.test(last.text));
    if (code[at] === "`") {
      [kind, text] = ["string", code.slice(at, endOfTemplate(code, at))];
    } else if (code[at] === "/" && !/^\/[/*]/.test(code.slice(at, at + 2)) && !operand && regex.test(code)) {
      [kind, text] = ["string", code.slice(at, regex.lastIndex)];
    } else {
      token.lastIndex = at;
      const { groups } = token.exec(code);
      [kind, text] = Object.entries(groups).find(([, value]) => value !== undefined);
    }
    if (kind === "space") {
      line ||= text.includes("\n");
    } else {
      if (kind === "sign" && closing[text]) brackets.push(tokens.length);
      if (kind === "sign" && /^[)\]}]$/.test(text) && brackets.length > 0) tokens[brackets.pop()].end = tokens.length;
      tokens.push({ kind, text, at, line });
      line = false;
    }
    at += text.length;
  }
  for (const i of brackets) tokens[i].end = tokens.length;
  return tokens;
}

function endOfTemplate(code, start) {
  for (let at = start + 1; at < code.length; at++) {
    if (code[at] === "\\") at++;
    else if (code[at] === "`") return at + 1;
    else if (code.startsWith("${", at)) {
      // What is in the braces is code again, and can have a template too.
      let depth = 1;
      for (at += 2; at < code.length && depth > 0; at++) {
        if (code[at] === "`") at = endOfTemplate(code, at) - 1;
        else if (code[at] === "{") depth++;
        else if (code[at] === "}") depth--;
      }
      at--;
    }
  }
  return code.length;
}

/** The tokens between two places, in which `end` counts from the first of them. */
function part(tokens, from, to = tokens.length) {
  return tokens.slice(from, to).map((t) => (t.end === undefined ? t : { ...t, end: t.end - from }));
}

/** Splits tokens where split says so, outside of brackets. It gets the token and its index. */
function splitAt(tokens, split) {
  const parts = [];
  let start = 0;
  for (let i = 0; i < tokens.length; i++) {
    const at = split(tokens[i], i);
    if (at) {
      parts.push(part(tokens, start, i));
      start = at === "before" ? i : i + 1;
    }
    if (tokens[i].end !== undefined) i = tokens[i].end;
  }
  parts.push(part(tokens, start));
  return parts.filter((p) => p.length > 0);
}

/** The statements at the top of a file, also where no semicolon ends one. */
function statementsOf(tokens) {
  return splitAt(tokens, (t, i) => {
    if (t.text === ";") return "at";
    const last = tokens[i - 1];
    if (!last || t.kind !== "word" || more.has(t.text)) return undefined;
    if (last.text === "}") return "before";
    return t.line && (last.kind === "string" || /^[)\]>!]$/.test(last.text) || (last.kind === "word" && !open.has(last.text))) ? "before" : undefined;
  });
}

const isSign = (t, ...texts) => t?.kind === "sign" && texts.includes(t.text);
const isWord = (t, ...texts) => t?.kind === "word" && texts.includes(t.text);
const commas = (tokens) => splitAt(tokens, (t) => (t.text === "," ? "at" : undefined));

/** What a file's exports show of its imports, as names in the file and modules. */
export function shownBy(code) {
  const declared = new Map(); // what each name at the top of the file shows
  const exported = [];
  for (let s of statementsOf(tokensOf(code))) {
    const isExport = isWord(s[0], "export");
    if (isExport) s = part(s, 1);
    if (isExport && (isSign(s[0], "{") || (isWord(s[0], "type") && isSign(s[1], "{")))) {
      const list = isSign(s[0], "{") ? 0 : 1;
      if (isWord(s[s[list].end + 1], "from")) continue; // an import too, which layers.mjs sees
      for (const item of commas(part(s, list + 1, s[list].end))) {
        const name = isWord(item[0], "type") && item.length > 1 && !isWord(item[1], "as") ? item[1] : item[0];
        exported.push({ name: name.text });
      }
      continue;
    }
    if (isExport && isWord(s[0], "default")) {
      exported.push(...(heritage(part(s, 1)) ?? ofValue(part(s, 1))));
      continue;
    }
    for (const { names, shows } of declarations(s)) {
      for (const name of names) declared.set(name, [...(declared.get(name) ?? []), ...shows]);
      if (isExport) exported.push(...shows);
    }
  }

  const names = new Set();
  const modules = new Set();
  const follow = ({ name, module }) => {
    if (module) modules.add(module);
    if (!name || names.has(name)) return;
    names.add(name);
    declared.get(name)?.forEach(follow);
  };
  exported.forEach(follow);
  return { names: [...names], modules: [...modules] };
}

/** The names that a statement declares, with what they show. */
function declarations(s) {
  while (isWord(s[0], "declare", "abstract")) s = part(s, 1);
  const name = s[1]?.text;
  if (isWord(s[0], "type") && s[1]?.kind === "word") return [{ names: [name], shows: ofType(part(s, 2)) }];
  if (isWord(s[0], "import") && isSign(s[2], "=")) return [{ names: [name], shows: ofValue(part(s, 3)) }];
  if (isWord(s[0], "class", "interface")) return [{ names: [name], shows: heritage(s) }];
  if (!isWord(s[0], "const", "let", "var") || isWord(s[1], "enum")) return [];
  s = part(s, 1);
  const values = splitAt(s, (t, i) => {
    if (!isSign(t, ",")) return undefined;
    // It can be one in <>, as in Map<string, Conn>. The name of a value has one of these after it.
    const next = (s[i + 1]?.end ?? i + 1) + 1;
    return next >= s.length || isSign(s[next], "=", ":", "!", ",") ? "at" : undefined;
  });
  return values.map((d) => {
    const equals = topmost(d, (t) => isSign(t, "="));
    const [left, right] = equals < 0 ? [d, []] : [part(d, 0, equals), part(d, equals + 1)];
    const value = ofValue(right);
    if (isSign(left[0], "[")) return { names: wordsIn(left), shows: ofType(part(left, left[0].end + 1)) }; // an element, as in a[0]
    if (isSign(left[0], "{")) return { names: wordsIn(left), shows: [...ofType(part(left, left[0].end + 1)), ...value] };
    return { names: [left[0].text], shows: [...ofType(part(left, 1)), ...value] };
  });
}

const wordsIn = (tokens) => tokens.filter((t) => t.kind === "word").map((t) => t.text);

function topmost(tokens, is) {
  for (let i = 0; i < tokens.length; i++) {
    if (is(tokens[i], i)) return i;
    if (tokens[i].end !== undefined) i = tokens[i].end;
  }
  return -1;
}

/** What a class or an interface is made from, or undefined if it is neither. */
function heritage(s) {
  while (isWord(s[0], "abstract")) s = part(s, 1);
  if (!isWord(s[0], "class", "interface")) return undefined;
  // What a class implements it has written out itself.
  const end = s.findIndex((t) => isWord(t, "implements"));
  const named = s[1]?.kind === "word" && !isWord(s[1], "extends", "implements");
  return ofType(part(s, named ? 2 : 1, end < 0 ? s.length : end));
}

/** What a type is made from. Fields, parameters and results are signatures, and left out. */
function ofType(tokens) {
  const shows = [];
  for (let i = 0; i < tokens.length; i++) {
    const t = tokens[i];
    if (isSign(t, "{")) {
      i = t.end;
    } else if (isSign(t, "(") && isSign(tokens[t.end + 1], "=>")) {
      i = endOfResult(tokens, t.end + 2) - 1;
    } else if (isWord(t, "import") && isSign(tokens[i + 1], "(")) {
      shows.push({ module: textOf(tokens[i + 2]) });
      i = tokens[i + 1].end;
    } else if (t.kind === "word" && !isSign(tokens[i - 1], ".")) {
      shows.push({ name: t.text });
    }
  }
  return shows;
}

/** Where the result of a function type ends: with the type argument that it is. */
function endOfResult(tokens, from) {
  let depth = 0;
  for (let i = from; i < tokens.length; i++) {
    const t = tokens[i];
    if (isSign(t, "<")) depth++;
    else if (depth === 0 && isSign(t, ">", ",")) return i;
    else if (isSign(t, ">")) depth--;
    else if (t.end !== undefined) i = t.end;
  }
  return tokens.length;
}

/**
 * What a value is, if it is one of another module or a part of one: `a`, `a.b`, `a["b"]`, or
 * several in an object or an array. What a call returns or an operator makes is the file's own.
 */
function ofValue(tokens) {
  const cast = topmost(tokens, (t, i) => i > 0 && isWord(t, "as", "satisfies") && !isSign(tokens[i - 1], ".", "?."));
  if (cast >= 0) {
    // The last one says what the type is. One before it is only on the way there.
    const types = splitAt(part(tokens, cast + 1), (t) => (isWord(t, "as", "satisfies") ? "at" : undefined));
    return [...ofValue(part(tokens, 0, cast)), ...ofType(types.at(-1) ?? [])];
  }
  while (isWord(tokens[0], "await")) tokens = part(tokens, 1);
  const [first] = tokens;
  if (!first) return [];
  if (isWord(first, "class")) return heritage(tokens);
  if (isSign(first, "{", "[") && first.end === tokens.length - 1) {
    return commas(part(tokens, 1, first.end)).flatMap((item) => {
      if (isSign(item[0], "...")) return ofValue(part(item, 1));
      const colon = isSign(first, "{") ? topmost(item, (t) => isSign(t, ":", "?")) : -1;
      return ofValue(isSign(item[colon], ":") ? part(item, colon + 1) : item);
    });
  }
  let shows;
  let next = 1;
  if (isSign(first, "(")) {
    shows = ofValue(part(tokens, 1, first.end));
    next = first.end + 1;
  } else if (isWord(first, "import", "require") && isSign(tokens[1], "(")) {
    shows = [{ module: textOf(tokens[2]) }];
    next = tokens[1].end + 1;
  } else if (first.kind === "word") {
    shows = [{ name: first.text }];
  } else {
    return [];
  }
  while (next < tokens.length) {
    if (isSign(tokens[next], "!")) next++;
    else if (isSign(tokens[next], ".", "?.") && tokens[next + 1]?.kind === "word") next += 2;
    else if (isSign(tokens[next], "[") && tokens[next + 1]?.kind === "string" && tokens[next].end === next + 2) next += 3;
    else return [];
  }
  return shows;
}

/** The text of a string, or undefined. */
function textOf(t) {
  return t?.kind === "string" ? t.text.slice(1, -1) : undefined;
}
