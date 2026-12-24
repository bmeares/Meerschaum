// The console's plugin source editor (`window.MrsmCodeEditor`), bundled by `build.sh` into
// `meerschaum/api/dash/assets/codemirror.bundle.js`. The page loads it only when a file is
// opened for editing (`assets/plugin_source.js`); reading a file never loads it.
//
//   const editor = window.MrsmCodeEditor.create(parent, {
//       doc, path, onChange(text), onSave(), vim: false,
//   });
//   editor.getText(); editor.setVim(true); editor.focus(); editor.destroy();

import {EditorState, Compartment} from '@codemirror/state';
import {
    EditorView, keymap, lineNumbers, highlightActiveLineGutter, highlightSpecialChars,
    drawSelection, dropCursor, rectangularSelection, crosshairCursor, highlightActiveLine,
} from '@codemirror/view';
import {defaultKeymap, history, historyKeymap, indentWithTab} from '@codemirror/commands';
import {
    indentOnInput, indentUnit, bracketMatching, foldGutter, foldKeymap, syntaxHighlighting,
    HighlightStyle, StreamLanguage,
} from '@codemirror/language';
import {searchKeymap, highlightSelectionMatches} from '@codemirror/search';
import {closeBrackets, closeBracketsKeymap} from '@codemirror/autocomplete';
import {tags} from '@lezer/highlight';
import {vim, Vim} from '@replit/codemirror-vim';
import {python} from '@codemirror/lang-python';
import {rust} from '@codemirror/lang-rust';
import {javascript} from '@codemirror/lang-javascript';
import {json} from '@codemirror/lang-json';
import {yaml} from '@codemirror/lang-yaml';
import {markdown} from '@codemirror/lang-markdown';
import {html} from '@codemirror/lang-html';
import {css} from '@codemirror/lang-css';
import {sql} from '@codemirror/lang-sql';
import {toml} from '@codemirror/legacy-modes/mode/toml';
import {shell} from '@codemirror/legacy-modes/mode/shell';
import {properties} from '@codemirror/legacy-modes/mode/properties';
import {dockerFile} from '@codemirror/legacy-modes/mode/dockerfile';

const VERSION = '6.43.15';

/** The language of a file, by its name (none: plain text). */
function languageFor(path) {
    const name = String(path || '').split('/').pop().toLowerCase();
    const suffix = name.includes('.') ? name.slice(name.lastIndexOf('.')) : '';
    if (name === 'dockerfile' || name.startsWith('dockerfile.')) return StreamLanguage.define(dockerFile);
    switch (suffix) {
        case '.py': case '.pyi': case '.pyw': return python();
        case '.rs': return rust();
        case '.js': case '.mjs': case '.cjs': return javascript();
        case '.jsx': return javascript({jsx: true});
        case '.ts': case '.mts': case '.cts': return javascript({typescript: true});
        case '.tsx': return javascript({typescript: true, jsx: true});
        case '.json': case '.ipynb': return json();
        case '.yaml': case '.yml': return yaml();
        case '.md': case '.markdown': return markdown();
        case '.html': case '.htm': return html();
        case '.css': return css();
        case '.sql': return sql();
        case '.toml': return StreamLanguage.define(toml);
        case '.sh': case '.bash': case '.zsh': return StreamLanguage.define(shell);
        case '.ini': case '.cfg': case '.conf': case '.env': return StreamLanguage.define(properties);
        default: return [];
    }
}

// The console's design tokens (`assets/00_tokens.css`), so the editor follows the theme; the
// highlighting is the reader's (`.source-token-*` in `assets/plugins.css`).
const COLORS = {
    keyword: 'var(--mrsm-syn-keyword)', string: 'var(--mrsm-syn-string)', comment: 'var(--mrsm-muted)',
    number: 'var(--mrsm-syn-number)', name: 'var(--mrsm-syn-function)', text: 'var(--mrsm-text)',
    muted: 'var(--mrsm-muted)', invalid: 'var(--mrsm-bad)', surface: 'var(--mrsm-surface)',
    raised: 'var(--mrsm-surface-2)', selected: 'var(--mrsm-selected)', field: 'var(--mrsm-field)',
    accent: 'var(--mrsm-accent)', line: '1px solid var(--mrsm-border)',
    fieldLine: '1px solid var(--mrsm-border-strong)',
    // Drawn over the selection, which must show through.
    activeLine: 'color-mix(in srgb, var(--mrsm-surface-2) 55%, transparent)',
    match: 'color-mix(in srgb, var(--mrsm-warn) 35%, transparent)',
};

const highlight = HighlightStyle.define([
    {tag: [tags.keyword, tags.controlKeyword, tags.moduleKeyword, tags.operatorKeyword,
        tags.definitionKeyword, tags.modifier, tags.self, tags.operator], color: COLORS.keyword},
    {tag: [tags.string, tags.special(tags.string), tags.regexp, tags.character, tags.docString],
        color: COLORS.string},
    {tag: [tags.comment, tags.lineComment, tags.blockComment, tags.docComment], color: COLORS.comment,
        fontStyle: 'italic'},
    {tag: [tags.number, tags.bool, tags.null, tags.atom, tags.standard(tags.variableName),
        tags.constant(tags.variableName)], color: COLORS.number},
    {tag: [tags.function(tags.variableName), tags.function(tags.propertyName),
        tags.definition(tags.function(tags.variableName)), tags.className, tags.typeName,
        tags.namespace, tags.macroName, tags.meta, tags.annotation, tags.attributeName,
        tags.tagName], color: COLORS.name},
    {tag: [tags.heading], color: COLORS.name, fontWeight: 'bold'},
    {tag: [tags.link, tags.url], color: COLORS.name, textDecoration: 'underline'},
    {tag: tags.emphasis, fontStyle: 'italic'},
    {tag: tags.strong, fontWeight: 'bold'},
    {tag: tags.invalid, color: COLORS.invalid},
]);

const theme = EditorView.theme({
    '&': {color: COLORS.text, backgroundColor: COLORS.surface, fontSize: 'var(--mrsm-text-sm)', height: '100%'},
    '.cm-scroller': {
        fontFamily: 'SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace',
        lineHeight: '1.5', overflow: 'auto',
    },
    '.cm-content': {caretColor: COLORS.accent, padding: '12px 0'},
    '.cm-cursor, .cm-dropCursor': {borderLeftColor: COLORS.accent, borderLeftWidth: '2px'},
    '&.cm-focused': {outline: 'none'},
    '&.cm-focused .cm-selectionBackground, .cm-selectionBackground, .cm-content ::selection':
        {backgroundColor: 'var(--mrsm-selected) !important'},
    '.cm-gutters': {backgroundColor: COLORS.surface, color: COLORS.muted, border: 'none',
        borderRight: COLORS.line},
    '.cm-lineNumbers .cm-gutterElement': {padding: '0 12px 0 16px', minWidth: '3.5em'},
    '.cm-activeLine': {backgroundColor: COLORS.activeLine},
    '.cm-activeLineGutter': {backgroundColor: COLORS.raised, color: COLORS.text},
    '.cm-foldPlaceholder': {backgroundColor: COLORS.selected, border: 'none', color: COLORS.text},
    '.cm-matchingBracket, &.cm-focused .cm-matchingBracket':
        {backgroundColor: COLORS.selected, outline: COLORS.fieldLine},
    '.cm-selectionMatch': {backgroundColor: COLORS.raised},
    '.cm-searchMatch': {backgroundColor: COLORS.match, outline: '1px solid var(--mrsm-warn)'},
    '.cm-searchMatch.cm-searchMatch-selected': {backgroundColor: COLORS.selected},
    '.cm-panels': {backgroundColor: COLORS.raised, color: COLORS.text},
    '.cm-panels.cm-panels-bottom': {borderTop: COLORS.line},
    '.cm-panel input, .cm-panel button': {fontSize: 'var(--mrsm-text-sm)'},
    '.cm-textfield': {backgroundColor: COLORS.field, color: COLORS.text, border: COLORS.fieldLine},
    '.cm-button': {backgroundImage: 'none', backgroundColor: COLORS.surface, color: COLORS.text,
        border: COLORS.fieldLine},
    '.cm-tooltip': {backgroundColor: COLORS.surface, color: COLORS.text, border: COLORS.line},
}, {dark: true});

// Vim's `:w` (and `:write`) saves through the editor that runs it.
const saveHandlers = new WeakMap();
Vim.defineEx('write', 'w', (cm) => {
    // `cm` is Vim's adapter; `cm.cm6` is the view.
    const save = saveHandlers.get(cm.cm6);
    if (save) save();
});

/**
 * An editor in `parent` holding `doc`. `onChange(text)` follows every edit; `onSave()` runs on
 * Ctrl+S / Cmd+S (and `:w` with `vim`). Tab indents; Escape then Tab moves the focus on (in Vim
 * mode, Escape is Vim's). `setVim(on)` switches Vim keybindings without reloading the text.
 */
function create(parent, options = {}) {
    const {doc = '', path = '', onChange = null, onSave = null} = options;
    const keys = new Compartment();
    // Vim's keymap must come before every other one.
    const mode = (on) => (on ? vim({status: true}) : []);
    const extensions = [
        keys.of(mode(!!options.vim)),
        lineNumbers(), highlightActiveLineGutter(), highlightSpecialChars(), history(), foldGutter(),
        drawSelection(), dropCursor(), EditorState.allowMultipleSelections.of(true), indentOnInput(),
        indentUnit.of('    '), EditorState.tabSize.of(4), syntaxHighlighting(highlight),
        bracketMatching(), closeBrackets(), rectangularSelection(), crosshairCursor(),
        highlightActiveLine(), highlightSelectionMatches(), theme, languageFor(path),
        EditorView.contentAttributes.of({'aria-label': `Edit ${path}`, spellcheck: 'false',
            autocapitalize: 'off', autocorrect: 'off'}),
        keymap.of([
            {key: 'Mod-s', preventDefault: true, run: () => { if (onSave) onSave(); return true; }},
            ...closeBracketsKeymap, ...defaultKeymap, ...searchKeymap, ...historyKeymap,
            ...foldKeymap, indentWithTab,
        ]),
        EditorView.updateListener.of((update) => {
            if (update.docChanged && onChange) onChange(update.state.doc.toString());
        }),
    ];
    const view = new EditorView({state: EditorState.create({doc, extensions}), parent});
    if (onSave) saveHandlers.set(view, onSave);
    let vimOn = !!options.vim;
    return {
        view,
        getText: () => view.state.doc.toString(),
        isVim: () => vimOn,
        setVim: (on) => {
            vimOn = !!on;
            view.dispatch({effects: keys.reconfigure(mode(vimOn))});
        },
        focus: () => view.focus(),
        destroy: () => view.destroy(),
    };
}

window.MrsmCodeEditor = {version: VERSION, create, languageFor};
