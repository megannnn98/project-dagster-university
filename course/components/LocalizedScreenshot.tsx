import React, {useState} from 'react';
import translations from './essentials-screenshot-translations.json';

type Label = [number, number, number, number, string, number, string, string, number?];
type Translation = {width: number; height: number; labels: Label[]};
const dictionary = translations as unknown as Record<string, Translation>;

export function LocalizedScreenshot({src, alt, title}: {src: string; alt?: string; title?: string}) {
  const [original, setOriginal] = useState(false);
  const key = src.match(/\/images\/(.*)\.png$/)?.[1] || '';
  const translation = dictionary[key];

  if (!translation) return <img src={src} alt={alt} title={title} />;

  const {width, height, labels} = translation;
  return (
    <span style={{display: 'block', margin: '1em 0'}}>
      <span style={{display: 'block', marginBottom: '0.4em', fontSize: '0.82em'}}>
        <button type="button" aria-pressed={!original} onClick={() => setOriginal(!original)}
          style={{border: '1px solid currentColor', borderRadius: 6, padding: '3px 9px', cursor: 'pointer'}}>
          {original ? 'Показать русский перевод' : 'Показать оригинал'}
        </button>
        {!original && <span style={{marginLeft: 8}}>Русские подписи</span>}
      </span>
      {original ? <img src={src} alt={alt} title={title} style={{margin: 0}} /> :
        <svg viewBox={`0 0 ${width} ${height}`} role="img" aria-label={alt || 'Учебная иллюстрация'}
          style={{width: '100%', height: 'auto', display: 'block'}}>
          <title>{alt || 'Учебная иллюстрация'}</title>
          <image href={src} width={width} height={height} preserveAspectRatio="none" />
          {labels.map(([x, y, w, h, label, size, bg, color, rotate], i) => {
            const lines = label.split('\n');
            const fontSize = Math.min(size, (rotate ? h : w) / Math.max(1, ...lines.map(s => s.length * 0.57)), (rotate ? w : h) / (lines.length * 1.15));
            const centered = rotate || lines.length > 1;
            return <g key={i}>
              <rect x={x} y={y} width={w} height={h} fill={bg} />
              <text x={centered ? x + w / 2 : x + 3}
                y={y + h / 2 - (lines.length - 1) * fontSize * 0.57}
                textAnchor={centered ? 'middle' : 'start'} dominantBaseline="central"
                fontFamily="Arial, DejaVu Sans, sans-serif" fontSize={fontSize} fill={color}
                transform={rotate ? `rotate(${rotate} ${x + w / 2} ${y + h / 2})` : undefined}>
                {lines.map((line, j) => <tspan key={j} x={centered ? x + w / 2 : x + 3}
                  dy={j === 0 ? 0 : fontSize * 1.14}>{line}</tspan>)}
              </text>
            </g>;
          })}
        </svg>}
    </span>
  );
}
