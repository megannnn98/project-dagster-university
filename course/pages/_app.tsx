import React from 'react';
import Head from 'next/head';
import {ImageLightbox} from '../components/ImageLightbox';

import 'prismjs';
// Import other Prism themes here
import 'prismjs/components/prism-bash.min';
import 'prismjs/themes/prism.css';

import '../styles/fonts.css';
import '../styles/globals.css';
import '../styles/prism.css';

import type {AppProps} from 'next/app';
import type {MarkdocNextJsPageProps} from '@markdoc/next.js';

const TITLE = 'Dagster University — русский перевод';
const DESCRIPTION = 'Учебные материалы Dagster University на русском языке';

function collectHeadings(node, sections = []) {
  if (node) {
    if (node.name === 'Heading') {
      const title = node.children[0];

      if (typeof title === 'string') {
        sections.push({
          ...node.attributes,
          title,
        });
      }
    }

    if (node.children) {
      for (const child of node.children) {
        collectHeadings(child, sections);
      }
    }
  }

  return sections;
}

export type MyAppProps = MarkdocNextJsPageProps;

export default function MyApp({Component, pageProps}: AppProps<MyAppProps>) {
  const {markdoc} = pageProps;
  const [readingMode, setReadingMode] = React.useState<'original' | 'simple'>('original');
  const hasReadingMode = markdoc?.frontmatter?.readingMode === true;

  let title = TITLE;
  let description = DESCRIPTION;
  if (markdoc) {
    if (markdoc.frontmatter.title) {
      title = markdoc.frontmatter.title;
    }
    if (markdoc.frontmatter.description) {
      description = markdoc.frontmatter.description;
    }
  }

  const toc = pageProps.markdoc?.content ? collectHeadings(pageProps.markdoc.content) : [];

  return (
    <>
      <Head>
        <title>{title}</title>
        <meta name="viewport" content="width=device-width, initial-scale=1.0" />
        <meta name="referrer" content="strict-origin" />
        <meta name="title" content={title} />
        <meta name="description" content={description} />
      </Head>
      <div className="page">
        <main className="prose max-w-5xl" data-reading-mode={hasReadingMode ? readingMode : undefined}>
          {hasReadingMode && (
            <div className="reading-mode-controls not-prose" role="group" aria-label="Версия текста">
              <span>Версия текста:</span>
              <button type="button" aria-pressed={readingMode === 'original'} onClick={() => setReadingMode('original')}>
                Оригинал
              </button>
              <button type="button" aria-pressed={readingMode === 'simple'} onClick={() => setReadingMode('simple')}>
                Объяснение для новичка
              </button>
            </div>
          )}
          <Component {...pageProps} />
        </main>
      </div>
      <ImageLightbox />
    </>
  );
}
