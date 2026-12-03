// Expressive Code options live here, not in astro.config.mjs, so the <Code> component can load
// them: the line-numbers plugin isn't serialisable.
import { defineEcConfig } from '@astrojs/starlight/expressive-code';
import { pluginLineNumbers } from '@expressive-code/plugin-line-numbers';
import { sqlloadDark, sqlloadLight } from './src/code-themes.mjs';

export default defineEcConfig({
	themes: [sqlloadDark, sqlloadLight],
	plugins: [pluginLineNumbers()],
	defaultProps: {
		showLineNumbers: true,
		// Plain boxes for shell snippets, without the fake terminal title bar. Output and messages
		// wrap, keeping their indent, so a long message reads without scrolling sideways.
		overridesByLang: {
			'bash,sh,shell,zsh,powershell': { frame: 'none', wrap: true },
			'console,text,txt,plaintext,ansi': { frame: 'none', showLineNumbers: false, wrap: true },
		},
	},
	styleOverrides: {
		borderRadius: '0',
		borderWidth: '1px',
		codeFontFamily: 'var(--sl-font-mono)',
		codeFontSize: '13px',
		codeLineHeight: '1.65',
		uiFontFamily: 'var(--sl-font)',
		frames: {
			shadowColor: 'transparent',
			inlineButtonBorder: 'transparent',
			inlineButtonBackgroundIdleOpacity: '0',
			inlineButtonBackgroundHoverOrFocusOpacity: '0.08',
			inlineButtonForeground: 'var(--sld-muted)',
			frameBoxShadowCssValue: 'none',
			editorTabBarBackground: 'var(--sld-code-bg)',
			editorActiveTabBackground: 'var(--sld-code-bg)',
			editorActiveTabIndicatorTopColor: 'var(--sld-primary)',
			editorTabBarBorderBottomColor: 'var(--sld-line)',
			terminalTitlebarBackground: 'var(--sld-code-bg)',
			terminalTitlebarBorderBottomColor: 'var(--sld-line)',
			terminalTitlebarDotsOpacity: '0.35',
			terminalBackground: 'var(--sld-code-bg)',
		},
		borderColor: 'var(--sld-line)',
	},
});
