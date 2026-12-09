import {readFileSync} from 'node:fs';
import path from 'node:path';
import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import {archiveBase, docsRedirects, versionPattern} from './src/components/DocVersions/releases.mjs';

// This runs in Node.js - Don't use client-side code here (browser APIs, JSX...)

const docsRelease = process.env.VIGILO_DOCS_RELEASE;
if (docsRelease && !versionPattern.test(docsRelease)) {
  throw new Error('VIGILO_DOCS_RELEASE must be a stable Vigilo release version');
}
const archive = process.env.VIGILO_DOCS_ARCHIVE === '1';
if (archive && !docsRelease) throw new Error('An archive build requires VIGILO_DOCS_RELEASE');

function optionalSiteUrl(name: string): string | undefined {
  const value = process.env[name]?.trim();
  if (archive || !value) return undefined;
  if (!/^https:\/\//i.test(value) || !URL.canParse(value)) {
    throw new Error(`${name} must be an absolute HTTPS URL`);
  }
  return value;
}

const pilotFormUrl = optionalSiteUrl('VIGILO_PILOT_FORM_URL');
const consoleUrl = optionalSiteUrl('VIGILO_SITE_CONSOLE_URL');
const baseUrl = archive ? `${archiveBase(docsRelease!)}/` : '/';
const packageManifest = readFileSync(path.resolve(__dirname, '../vigilo/Cargo.toml'), 'utf8');
const packageSection = packageManifest.match(/^\[package\]\s*\n([^[]*)/m)?.[1];
const previewVersion = packageSection?.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
if (!previewVersion) throw new Error('The Vigilo crate must declare an explicit version');

const config: Config = {
  title: 'Agent Vigilo',
  tagline: 'Distributed Evaluation and Deployment Gating for Generative AI Systems',
  favicon: 'img/favicon.svg',
  staticDirectories: ['static', '../vigilo/fixtures'],
  headTags: [
    ...(!archive ? [{
      tagName: 'link',
      attributes: {rel: 'manifest', href: '/manifest.webmanifest'},
    }] : []),
    {
      tagName: 'link',
      attributes: {rel: 'alternate icon', type: 'image/x-icon', href: `${baseUrl}img/favicon.ico`},
    },
    {
      tagName: 'link',
      attributes: {rel: 'apple-touch-icon', sizes: '180x180', href: `${baseUrl}img/apple-touch-icon.png`},
    },
  ],

  // Future flags, see https://docusaurus.io/docs/api/docusaurus-config#future
  future: {
    v4: true, // Improve compatibility with the upcoming Docusaurus v4
  },

  // Set the production url of your site here
  url: 'https://agentvigilo.com',
  // Set the /<baseUrl>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl,
  customFields: {
    docsRelease: docsRelease ?? null,
    docsBeta: (docsRelease ?? previewVersion).startsWith('0.'),
    pilotFormUrl: pilotFormUrl ?? null,
  },

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: 'agent-vigilo', // Usually your GitHub org/user name.
  projectName: 'vigilo', // Usually your repo name.

  onBrokenLinks: 'throw',

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  markdown: {
    mermaid: true,
  },

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          editUrl: archive ? undefined : 'https://github.com/agent-vigilo/vigilo/tree/main/web/',
        },
        blog: false,
        pages: archive ? {exclude: ['index.tsx']} : {},
        sitemap: {
          changefreq: null,
          ignorePatterns: [`${baseUrl}search`, `${baseUrl}docs`, `${baseUrl}docs/category/guides`],
          priority: null,
        },
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themes: [
    '@docusaurus/theme-mermaid',
    [
      '@easyops-cn/docusaurus-search-local',
      {
        hashed: true,
        indexDocs: true,
        indexBlog: false,
        indexPages: !archive,
        language: ['en'],
      },
    ],
  ],

  plugins: [
    ['@docusaurus/plugin-client-redirects', {redirects: docsRedirects}],
    function mermaidSourceLoader() {
      return {
        name: 'mermaid-source-loader',
        configureWebpack() {
          return {
            module: {
              rules: [
                {
                  test: /\.mmd$/i,
                  type: 'asset/source',
                },
              ],
            },
          };
        },
      };
    },
  ],

  themeConfig: {
    image: 'img/social-card.png',
    metadata: [
      {
        name: 'keywords',
        content:
          'Agent Vigilo, AI evaluation infrastructure, generative AI evaluation, LLM evaluation, agent evaluation, deployment gating, CI gates, WASM evaluators, durable evaluation runs, evaluator registry',
      },
      {
        property: 'og:type',
        content: 'website',
      },
      {
        name: 'twitter:card',
        content: 'summary_large_image',
      },
    ],
    colorMode: {
      defaultMode: 'dark',
      respectPrefersColorScheme: true,
    },
    navbar: {
      title: 'Agent Vigilo',
      logo: {
        alt: 'Agent Vigilo',
        src: 'img/logo.svg',
        srcDark: 'img/logo-dark.svg',
        href: archive ? 'https://agentvigilo.com/' : undefined,
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'tutorialSidebar',
          position: 'left',
          label: 'Docs',
        },
        {
          to: '/docs/glossary',
          label: 'Glossary',
          position: 'left',
        },
        {
          href: 'https://github.com/agent-vigilo/vigilo',
          label: 'GitHub',
          position: 'right',
        },
        ...(consoleUrl ? [{
          href: consoleUrl,
          label: 'Cloud Console',
          position: 'right' as const,
        }] : []),
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: 'Docs',
          items: [
            {
              label: 'Getting Started',
              to: '/docs/guides/getting-started',
            },
            {
              label: 'Architecture',
              to: '/docs/architecture/',
            },
            {
              label: 'Glossary',
              to: '/docs/glossary',
            },
          ],
        },
        {
          title: 'Community',
          items: [
            {
              label: 'Stack Overflow',
              href: 'https://stackoverflow.com/questions/tagged/agent-vigilo',
            },
            {
              label: 'X',
              href: 'https://x.com/agentvigilo',
            },
          ],
        },
        {
          title: 'More',
          items: [
            {
              label: 'GitHub',
              href: 'https://github.com/agent-vigilo/vigilo',
            },
          ],
        },
      ],
      copyright: "Copyright (c) 2026 Gregory Langlais",
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
