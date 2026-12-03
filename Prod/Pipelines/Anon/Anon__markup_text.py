# Databricks notebook source
"""markup_text (MARKUP_NORMALISE_V1, 2026-12-01): document markup -> plain text for bronze anonymisation and silver.

Two parts:
  1. striprtf 0.0.32, vendored verbatim (BSD-3-Clause, licence below). Silver used the pip package of the same
     version through an optional import; vendoring makes the anon engine and silver run identical code with no
     cluster library dependency.
  2. to_plain_text(value): RTF, HL7 v2 escapes, HTML/XHTML/XML and character entities -> plain text.
Pure Python, no Spark import: the silver Spark wrapper lives in the silver module that imports this file.
"""

# ---------------------------------------------------------------------------------------------------------------
# Part 1: striprtf 0.0.32 (https://github.com/joshy/striprtf), verbatim below this licence.
# ---------------------------------------------------------------------------------------------------------------
# BSD 3-Clause License
#
# Copyright (c) 2018, Joshy Cyriac
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:
#
# * Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.
#
# * Redistributions in binary form must reproduce the above copyright notice,
#   this list of conditions and the following disclaimer in the documentation
#   and/or other materials provided with the distribution.
#
# * Neither the name of the copyright holder nor the names of its
#   contributors may be used to endorse or promote products derived from
#   this software without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

import re
import codecs

"""
Taken from https://gist.github.com/gilsondev/7c1d2d753ddb522e7bc22511cfb08676
and modified for better output of tables.
"""

# fmt: off
# control words which specify a "destination".
destinations = frozenset((
    'aftncn','aftnsep','aftnsepc','annotation','atnauthor','atndate','atnicn','atnid',
    'atnparent','atnref','atntime','atrfend','atrfstart','author','background',
    'bkmkend','bkmkstart','blipuid','buptim','category','colorschememapping',
    'colortbl','comment','company','creatim','datafield','datastore','defchp','defpap',
    'do','doccomm','docvar','dptxbxtext','ebcend','ebcstart','factoidname','falt',
    'fchars','ffdeftext','ffentrymcr','ffexitmcr','ffformat','ffhelptext','ffl',
    'ffname','ffstattext','file','filetbl','fldinst','fldtype','fonttbl',
    'fname','fontemb','fontfile','footer','footerf','footerl','footerr',
    'footnote','formfield','ftncn','ftnsep','ftnsepc','g','generator','gridtbl',
    'header','headerf','headerl','headerr','hl','hlfr','hlinkbase','hlloc','hlsrc',
    'hsv','htmltag','info','keycode','keywords','latentstyles','lchars','levelnumbers',
    'leveltext','lfolevel','linkval','list','listlevel','listname','listoverride',
    'listoverridetable','listpicture','liststylename','listtable',
    'lsdlockedexcept','macc','maccPr','mailmerge','maln','malnScr','manager','margPr',
    'mbar','mbarPr','mbaseJc','mbegChr','mborderBox','mborderBoxPr','mbox','mboxPr',
    'mchr','mcount','mctrlPr','md','mdeg','mdegHide','mden','mdiff','mdPr','me',
    'mendChr','meqArr','meqArrPr','mf','mfName','mfPr','mfunc','mfuncPr','mgroupChr',
    'mgroupChrPr','mgrow','mhideBot','mhideLeft','mhideRight','mhideTop','mhtmltag',
    'mlim','mlimloc','mlimlow','mlimlowPr','mlimupp','mlimuppPr','mm','mmaddfieldname',
    'mmath','mmathPict','mmathPr','mmaxdist','mmc','mmcJc','mmconnectstr',
    'mmconnectstrdata','mmcPr','mmcs','mmdatasource','mmheadersource','mmmailsubject',
    'mmodso','mmodsofilter','mmodsofldmpdata','mmodsomappedname','mmodsoname',
    'mmodsorecipdata','mmodsosort','mmodsosrc','mmodsotable','mmodsoudl',
    'mmodsoudldata','mmodsouniquetag','mmPr','mmquery','mmr','mnary','mnaryPr',
    'mnoBreak','mnum','mobjDist','moMath','moMathPara','moMathParaPr','mopEmu',
    'mphant','mphantPr','mplcHide','mpos','mr','mrad','mradPr','mrPr','msepChr',
    'mshow','mshp','msPre','msPrePr','msSub','msSubPr','msSubSup','msSubSupPr','msSup',
    'msSupPr','mstrikeBLTR','mstrikeH','mstrikeTLBR','mstrikeV','msub','msubHide',
    'msup','msupHide','mtransp','mtype','mvertJc','mvfmf','mvfml','mvtof','mvtol',
    'mzeroAsc','mzeroDesc','mzeroWid','nesttableprops','nextfile','nonesttables',
    'objalias','objclass','objdata','object','objname','objsect','objtime','oldcprops',
    'oldpprops','oldsprops','oldtprops','oleclsid','operator','panose','password',
    'passwordhash','pgp','pgptbl','picprop','pict','pn','pnseclvl','pntext','pntxta',
    'pntxtb','printim','private','propname','protend','protstart','protusertbl','pxe',
    'result','revtbl','revtim','rsidtbl','rxe','shp','shpgrp','shpinst',
    'shppict','shprslt','shptxt','sn','sp','staticval','stylesheet','subject','sv',
    'svb','tc','template','themedata','title','txe','ud','upr','userprops',
    'wgrffmtfilter','windowcaption','writereservation','writereservhash','xe','xform',
    'xmlattrname','xmlattrvalue','xmlclose','xmlname','xmlnstbl',
    'xmlopen',
))
# fmt: on
charset_map = {
    0: "cp1252",  # Default
    42: "cp1252",  # Symbol
    77: "mac_roman",  # Mac Roman
    78: "mac_japanese",  # Mac Japanese
    79: "mac_chinesetrad",  # Mac Traditional Chinese
    80: "mac_korean",  # Mac Korean
    81: "mac_arabic",  # Mac Arabic
    82: "mac_hebrew",  # Mac Hebrew
    83: "mac_greek",  # Mac Greek
    84: "mac_cyrillic",  # Mac Cyrillic
    85: "mac_chinesesimp",  # Mac Simplified Chinese
    86: "mac_rumanian",  # Mac Romanian
    87: "mac_ukrainian",  # Mac Ukrainian
    88: "mac_thai",  # Mac Thai
    89: "mac_ce",  # Mac Central European
    128: "cp932",  # Japanese
    129: "cp949",  # Korean
    130: "cp1361",  # Johab (Korean)
    134: "cp936",  # Simplified Chinese (GBK)
    136: "cp950",  # Traditional Chinese (Big5)
    161: "cp1253",  # Greek
    162: "cp1254",  # Turkish
    163: "cp1258",  # Vietnamese
    177: "cp1255",  # Hebrew
    178: "cp1256",  # Arabic
    186: "cp1257",  # Baltic
    204: "cp1251",  # Cyrillic
    222: "cp874",  # Thai
    238: "cp1250",  # Eastern European
    254: "cp437",  # OEM United States
    255: "cp850",  # OEM Multilingual Latin 1
}

# Translation of some special characters.
# and section characters reset formatting
sectionchars = {"par": "\n", "sect": "\n\n", "page": "\n\n"}
specialchars = {
    **{
        "line": "\n",
        "tab": "\t",
        "emdash": "\u2014",
        "endash": "\u2013",
        "emspace": "\u2003",
        "enspace": "\u2002",
        "qmspace": "\u2005",
        "bullet": "\u2022",
        "lquote": "\u2018",
        "rquote": "\u2019",
        "ldblquote": "\u201C",
        "rdblquote": "\u201D",
        "row": "\n",
        "cell": "|",
        "nestcell": "|",
        "~": "\xa0",
        "\n": "\n",
        "\r": "\r",
        "{": "{",
        "}": "}",
        "\\": "\\",
        "-": "\xad",
        "_": "\u2011",
    },
    **sectionchars,
}

PATTERN = re.compile(
    r"\\([a-z]{1,32})(-?\d{1,10})?[ ]?|\\'([0-9a-f]{2})|\\([^a-z])|([{}])|[\r\n]+|(.)",
    re.IGNORECASE,
)

HYPERLINKS = re.compile(
    r"(\{\\field\{\s*\\\*\\fldinst\{.*HYPERLINK\s(\".*\")\}{2}\s*\{.*?\s+(.*?)\}{2,3})",
    re.IGNORECASE,
)


def remove_pict_groups(rtf_text):
    """
    Remove all \\pict groups with binary data from the RTF text.
    If no binary-encoded \\pict groups are found, return the original text.
    See issue 58
    """
    # Fast check to see if \pict and \bin exist together in the text
    if "\\pict" not in rtf_text or "\\bin" not in rtf_text:
        return rtf_text
    result = []  # Stores the final RTF text without binary-encoded \pict groups
    i = 0
    n = len(rtf_text)
    in_pict = False  # Flag to track if we're inside a \pict group
    binary_length = 0  # Length of binary data to skip

    while i < n:
        if not in_pict and rtf_text.startswith("\\pict", i):
            # Start of a \pict group
            in_pict = True
            i += len("\\pict")  # Skip the \pict keyword
            continue

        if in_pict:
            if rtf_text.startswith("\\bin", i):
                # Extract the length of binary data
                i += len("\\bin")
                length_str = ""
                while i < n and rtf_text[i].isdigit():
                    length_str += rtf_text[i]
                    i += 1
                binary_length = int(length_str)
                # Skip the binary data
                i += binary_length
                continue
            elif rtf_text[i] == "}":
                # End of the \pict group
                in_pict = False
                i += 1  # Skip the closing brace
                continue

        if not in_pict:
            # Append characters outside \pict groups
            result.append(rtf_text[i])

        i += 1  # Move to the next character

    return "".join(result)

FONTTABLE = re.compile(r"\\f(\d+).*?\\fcharset(\d+).*?([^;]+);")

def rtf_to_text(text, encoding="cp1252", errors="strict"):
    """Converts the rtf text to plain text.

    Parameters
    ----------
    text : str
        The rtf text
    encoding : str
        Input encoding which is ignored if the rtf file contains an explicit codepage directive,
        as it is typically the case. Defaults to `cp1252` encoding as it the most commonly used.
    errors : str
        How to handle encoding errors. Default is "strict", which throws an error. Another
        option is "ignore" which, as the name says, ignores encoding errors.

    Returns
    -------
    str
        the converted rtf text as a python unicode string
    """
    # Preprocess the RTF text to remove \pict groups
    text = remove_pict_groups(text)

    text = re.sub(
        HYPERLINKS, "\\1(\\2)", text
    )  # captures links like link_text(http://link_dest)
    stack = []
    fonttbl = {}
    default_font = None
    current_font = None
    ignorable = False  # Whether this group (and all inside it) are "ignorable".
    suppress_output = False  # Whether this group (and all inside it) are "ignorable".
    ucskip = 1  # Number of ASCII characters to skip after a unicode character.
    curskip = 0  # Number of ASCII characters left to skip
    hexes = None
    out = ""

    # Simplified font table regex
    fonttbl_matches = FONTTABLE.findall(text)
    for font_id, fcharset, font_name in fonttbl_matches:
        fonttbl[font_id] = {
            "name": font_name.strip(),
            "charset": fcharset,
            "encoding": charset_map.get(int(fcharset), encoding),
        }
    for match in PATTERN.finditer(text):
        word, arg, _hex, char, brace, tchar = match.groups()
        if hexes and not _hex:
            # Decode accumulated hexes
            out += bytes.fromhex(hexes).decode(
                encoding=fonttbl.get(current_font, {"encoding": encoding}).get(
                    "encoding", encoding
                ),
                errors=errors,
            )
            hexes = None
        if brace:
            curskip = 0
            if brace == "{":
                # Push state
                stack.append((ucskip, ignorable, suppress_output))
            elif brace == "}":
                # Pop state
                if stack:
                    ucskip, ignorable, suppress_output = stack.pop()
                # sample_3.rtf throws an IndexError because of stack being empty.
                # don't know right now how this could happen, so for now this is
                # a ugly hack to prevent it
                else:
                    ucskip = 0
                    ignorable = True
        elif char:  # \x (not a letter)
            curskip = 0
            if char in specialchars:
                if char in sectionchars:
                    current_font = default_font
                if not ignorable:
                    out += specialchars[char]
            elif char == "*":
                ignorable = True
        elif word:  # \foo
            curskip = 0
            if word in destinations:
                ignorable = True
            # http://www.biblioscape.com/rtf15_spec.htm#Heading8
            elif word == "ansicpg":
                encoding = f"cp{arg}"
                try:
                    codecs.lookup(encoding)
                except LookupError:
                    encoding = "utf8"
            if ignorable or suppress_output:
                pass
            elif word in specialchars:
                out += specialchars[word]
            elif word == "uc":
                ucskip = int(arg)
            elif word == "u":
                # because of https://github.com/joshy/striprtf/issues/6
                if arg is None:
                    curskip = ucskip
                else:
                    c = int(arg)
                    if c < 0:
                        c += 0x10000
                    out += chr(c)
                    curskip = ucskip
            elif word == "f":
                current_font = arg
            elif word == "deff":
                default_font = arg
            elif word == "fonttbl":
                suppress_output = True
            elif word == "colortbl":
                suppress_output = True

        elif _hex:  # \'xx
            if curskip > 0:
                curskip -= 1
            elif not ignorable:
                # Accumulate hex characters to decode later
                if not hexes:
                    hexes = _hex
                else:
                    hexes += _hex
        elif tchar:
            if curskip > 0:
                curskip -= 1
            elif not ignorable and not suppress_output:
                out += tchar

    return out

# ---------------------------------------------------------------------------------------------------------------
# MARKUP_NORMALISE_V1: document markup -> plain text
# ---------------------------------------------------------------------------------------------------------------
# One function, to_plain_text(value), used in two places so both see the same plain text:
#   - the bronze anonymiser (Anon__anon_engine) runs it on every scalar source text before redaction, so names
#     written with RTF escapes, HL7 escapes or HTML entities are visible to the name matcher;
#   - silver runs it on free-text columns (raw text lanes, and anonymised outputs not yet redone) on the way in.
#
# What it converts, in this order (each step runs only when its markup is present):
#   1. C0 control characters (NUL padding etc.) are removed; tab, LF and CR are kept; form feed becomes LF.
#   2. A whole RTF document ("{\rtf...") becomes text with the vendored striprtf 0.0.32 above.
#   3. HL7 v2 escape sequences (\.br\ \T\ \S\ \R\ \E\ \F\ \H\ \N\ \Xhhhh\ ...) become the characters they stand for.
#   4. A whole HTML/XHTML/XML document becomes text (block tags -> line breaks); inside plain text only known HTML
#      tags are converted, so text such as "<5mm" or "<less than>" is left alone.
#   5. HTML character entities (&amp; &#10; &nbsp; ...) become characters.
#   6. When anything changed: unusual spaces -> space, trailing spaces trimmed, 3+ blank lines -> 1 blank line.
# A value with none of this markup is returned unchanged (same object), so plain text never changes and its hashes
# stay stable. The function is idempotent: to_plain_text(to_plain_text(x)) == to_plain_text(x).
# On any parser error the step is skipped and the value carries on: text is never erased by this function.
# A value that is only control characters/whitespace once cleaned becomes None (e.g. NUL-padded code meanings).

import html as _html
import re as _re
from html.parser import HTMLParser as _HTMLParser

MARKUP_NORMALISER_VERSION = "markup-plain-v1"

# Java-compatible superset of everything to_plain_text converts. Spark callers test it first (rlike) and only send
# matching values to Python; to_plain_text itself returns non-matching values unchanged anyway.
MARKUP_SNIFF_REGEX = (
    r"[\x00-\x08\x0B\x0C\x0E-\x1F]"
    r"|\{\\rtf"
    r"|\\(X[0-9A-Fa-f]{2,}|[TSREFHN]|\.(br|sp|in|ti|fi|nf|ce|sk)[^\\]{0,6})\\"
    r"|</?[A-Za-z][A-Za-z0-9]{0,9}(\s[^<>]{0,4000})?/?>"
    r"|<[?!][A-Za-z]"
    r"|&(#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});"
)


# ---- 1. control characters ----
_CONTROL = _re.compile(r"[\x00-\x08\x0B\x0E-\x1F]")


def _strip_controls(text):
    """Remove C0 controls except tab/LF/CR; a form feed (page break) becomes a line break."""
    return _CONTROL.sub("", text.replace("\x0c", "\n"))


# ---- 2. RTF ----
def _is_rtf_document(text):
    """True when the value is a whole RTF document (the only RTF form seen in the estate)."""
    return text.lstrip()[:5] == "{\\rtf"


def _rtf_document_to_text(text):
    """RTF document -> text with the vendored striprtf; the original text if parsing fails or yields nothing."""
    try:
        plain = rtf_to_text(text, errors="ignore")
    except Exception:  # noqa: BLE001 - keep the text rather than lose it
        return text
    return plain if plain and plain.strip() else text


# ---- 3. HL7 v2 escapes ----
# Formatting commands (\.br\ line break, \.sp\ / \.sp n\ blank lines, \.ce\ centre = new line) become line breaks;
# indent/fill commands (\.in n\ \.ti n\ \.fi\ \.nf\ \.sk n\) and highlight on/off (\H\ \N\) carry no text.
_HL7_SIMPLE = {"F": "|", "S": "^", "T": "&", "R": "~", "E": "\\", "H": "", "N": ""}
_HL7_ESCAPE = _re.compile(
    r"(?:\\X[0-9A-Fa-f]{2,}\\)+"                       # one or more hex escapes in a row (UTF-16 pairs stay together)
    r"|\\[FSTREHN]\\"
    r"|\\\.(?:br|ce)\\"
    r"|\\\.sp(?:[ ]?[+-]?[0-9]{1,3})?\\"
    r"|\\\.(?:in|ti|sk)[ ]?[+-]?[0-9]{1,3}\\"
    r"|\\\.(?:fi|nf)\\"
)


def _decode_hl7_hex(run):
    """A run of \\Xhhhh\\ escapes -> characters.

    Four-hex-digit groups are UTF-16 code units (\\X2019\\ = right quote; a surrogate pair arrives as two escapes);
    two-hex-digit groups are single bytes (\\X09\\ = tab, \\X0D\\\\X0A\\ = CRLF) read as cp1252.
    Undecodable runs are left as they were.
    """
    groups = _re.findall(r"\\X([0-9A-Fa-f]+)\\", run)
    try:
        if all(len(g) % 4 == 0 for g in groups):
            raw = bytes.fromhex("".join(groups))
            return raw.decode("utf-16-be", "surrogatepass").encode("utf-16", "surrogatepass").decode("utf-16")
        if all(len(g) % 2 == 0 for g in groups):
            return bytes.fromhex("".join(groups)).decode("cp1252", "replace")
    except (ValueError, UnicodeError):
        pass
    return run


def _hl7_replacement(match):
    """The text one HL7 escape stands for."""
    token = match.group(0)
    if token.startswith("\\X"):
        return _decode_hl7_hex(token)
    if token[1] in _HL7_SIMPLE and len(token) == 3:
        return _HL7_SIMPLE[token[1]]
    if token.startswith(("\\.br", "\\.ce", "\\.sp")):
        return "\n"
    return ""  # \.in \.ti \.sk \.fi \.nf


def _decode_hl7_escapes(text):
    """Replace every HL7 v2 escape sequence (only called when one is present)."""
    return _HL7_ESCAPE.sub(_hl7_replacement, text)


# ---- 4. HTML / XHTML / XML ----
_BLOCK_TAGS = frozenset({
    "p", "div", "br", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6", "tr", "table", "thead", "tbody",
    "section", "article", "header", "footer", "blockquote", "pre", "hr", "dl", "dt", "dd", "body", "html",
})
_INLINE_TAGS = frozenset({"span", "b", "i", "u", "strong", "em", "font", "a", "sub", "sup", "small", "big", "s",
                          "strike", "col", "colgroup", "td", "th", "label", "center", "abbr", "code"})
_SKIP_CONTENT_TAGS = frozenset({"script", "style", "head"})
_KNOWN_HTML_TAG = _re.compile(
    r"</?(" + "|".join(sorted(_BLOCK_TAGS | _INLINE_TAGS, key=len, reverse=True)) + r")(\s[^<>]{0,4000})?/?>",
    _re.IGNORECASE,
)
# A value holding an XML declaration, a doctype, <html> or <body> anywhere is a document (Word-exported HTML often
# opens with comments, <meta> or <style> before <html>).
_DOCUMENT_DECLARED = _re.compile(r"<\?xml|<!doctype|<html[\s>]|<body[\s>]", _re.IGNORECASE)
_DOCUMENT_ROOT = _re.compile(r"^\s*<([A-Za-z][\w:.-]*)(\s[^<>]*)?>")
# A value that opens with a known HTML element is an HTML fragment (Cerner Dynamic Documentation:
# <div class="ddfreetext" contenteditable=...>, sometimes cut short or with '>' inside attribute values).
_HTML_FRAGMENT_START = _re.compile(
    r"^\s*<(div|p|span|table|ul|ol|h[1-6]|font|b|i|u|strong|em|br)[\s/>]", _re.IGNORECASE)


class _TextExtractor(_HTMLParser):
    """Collects the text of an HTML/XHTML/XML document: block elements and unknown (XML) elements start new
    lines, list items get a "- " bullet, table cells a tab, and script/style/head content is dropped."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts, self.skip_depth = [], 0

    def handle_starttag(self, tag, attrs):
        if tag in _SKIP_CONTENT_TAGS:
            self.skip_depth += 1
        elif tag == "li":
            self.parts.append("\n- ")
        elif tag in ("td", "th"):
            self.parts.append("\t")
        elif tag in _BLOCK_TAGS or tag not in _INLINE_TAGS:
            self.parts.append("\n")

    def handle_startendtag(self, tag, attrs):
        if tag in _BLOCK_TAGS or tag not in _INLINE_TAGS:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in _SKIP_CONTENT_TAGS:
            self.skip_depth = max(0, self.skip_depth - 1)
        elif tag == "li":
            return  # the next item's "- " already starts a new line
        elif tag in _BLOCK_TAGS or tag not in _INLINE_TAGS:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.skip_depth:
            self.parts.append(data)


def _is_markup_document(text):
    """True when the value is an HTML/XHTML/XML document: it contains an XML declaration, a doctype, <html> or <body>,
    or its first element is closed by the value's last tag (<report>...</report>). Plain text that only contains
    angle brackets ("<less than 5>", "<name@nhs.net>") is not a document."""
    if _DOCUMENT_DECLARED.search(text) or _HTML_FRAGMENT_START.match(text):
        return True
    root = _DOCUMENT_ROOT.match(text)
    return bool(root) and text.rstrip().lower().endswith(f"</{root.group(1).lower()}>")


def _markup_document_to_text(text):
    """HTML/XML document -> text; the original text if parsing fails. A document that parses but holds no text
    (Cerner templates with only empty <div>s) becomes "" (then None): it has no content to publish."""
    try:
        parser = _TextExtractor()
        parser.feed(text)
        parser.close()
        return "".join(parser.parts)
    except Exception:  # noqa: BLE001 - keep the text rather than lose it
        return text


def _inline_tag_replacement(match):
    """A known HTML tag inside plain text: block tags become a line break (li a bullet), inline tags vanish."""
    tag = match.group(1).lower()
    closing = match.group(0).startswith("</")
    if tag == "li":
        return "" if closing else "\n- "
    if tag in ("td", "th"):
        return "" if closing else "\t"
    return "\n" if tag in _BLOCK_TAGS else ""


# ---- 5. entities ----
_ENTITY = _re.compile(r"&(#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});")


def _entity_replacement(match):
    """One character entity -> its character; an unknown named entity is left as written."""
    decoded = _html.unescape(match.group(0))
    return match.group(0) if decoded == match.group(0) else decoded


# ---- 6. whitespace tidy (only after a conversion) ----
_ODD_SPACES = _re.compile(r"[  -   　]")
_TRAILING_SPACE = _re.compile(r"[ \t]+\n")
_MANY_BLANK_LINES = _re.compile(r"\n{3,}")


def _tidy_whitespace(text):
    """Converted text: odd spaces -> space, CRLF/CR -> LF, trailing spaces trimmed, at most one blank line."""
    text = _ODD_SPACES.sub(" ", text).replace("\r\n", "\n").replace("\r", "\n")
    text = _TRAILING_SPACE.sub("\n", text)
    return _MANY_BLANK_LINES.sub("\n\n", text).strip()


# ---- the public function ----
def _convert_once(text):
    """One pass of steps 2-5 over control-free text."""
    if _is_rtf_document(text):
        text = _rtf_document_to_text(text)
    if "\\" in text and _HL7_ESCAPE.search(text):
        text = _decode_hl7_escapes(text)
    if "<" in text:
        if _is_markup_document(text):
            text = _markup_document_to_text(text)
        elif _KNOWN_HTML_TAG.search(text):
            text = _KNOWN_HTML_TAG.sub(_inline_tag_replacement, text)
    if "&" in text and _ENTITY.search(text):
        text = _ENTITY.sub(_entity_replacement, text)
    # Conversion itself can emit control characters (RTF \'00, &#0;, \X00\): strip them again.
    return _strip_controls(text)


def to_plain_text(value):
    """Document markup -> plain text (see the section header). Non-strings and markup-free text pass unchanged.

    Passes repeat until nothing changes (at most 4): XML documents in the blob feed carry escaped HTML
    (&lt;br&gt;), which only becomes a tag after the first pass decodes it. Repeating to a fixed point is also what
    makes the function idempotent.
    """
    if not isinstance(value, str) or not value:
        return value
    text = _strip_controls(value)
    for _ in range(4):
        converted = _convert_once(text)
        if converted == text:
            break
        text = converted
    if text == value:
        return value
    text = _tidy_whitespace(text)
    return text if text else None


# ---- Spark helpers (pyspark imported on first use, so the anon engine and unit tests need no Spark) ----
_PLAIN_TEXT_UDF = None


def plain_text_column(column):
    """Spark Column -> the same column with to_plain_text applied.

    Only values matching MARKUP_SNIFF_REGEX are sent to Python: every other row hands the UDF a NULL (almost free
    to serialise) and keeps its own value. The UDF is deterministic, so Lakeflow can still refresh incrementally.
    """
    global _PLAIN_TEXT_UDF
    from pyspark.sql import functions as F
    if _PLAIN_TEXT_UDF is None:
        _PLAIN_TEXT_UDF = F.udf(to_plain_text, "string")
    text = column.cast("string")
    has_markup = F.coalesce(text.rlike(MARKUP_SNIFF_REGEX), F.lit(False))
    return F.when(has_markup, _PLAIN_TEXT_UDF(F.when(has_markup, text))).otherwise(column)


def plain_text_columns(df, columns):
    """DataFrame with plain_text_column applied to each listed column that exists (others are ignored)."""
    for name in columns:
        if name in df.columns:
            df = df.withColumn(name, plain_text_column(df[name]))
    return df

