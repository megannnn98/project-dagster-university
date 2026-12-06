import React from 'react';

// A single native modal for every Markdown illustration, including table images.
export function ImageLightbox() {
  const dialog = React.useRef<HTMLDialogElement>(null);
  const trigger = React.useRef<HTMLAnchorElement>(null);
  const viewport = React.useRef<HTMLDivElement>(null);
  const [image, setImage] = React.useState<{src: string; alt: string} | null>(null);
  const [actualSize, setActualSize] = React.useState(false);

  React.useEffect(() => {
    function open(event: MouseEvent) {
      if (event.defaultPrevented || event.button !== 0 || event.ctrlKey ||
          event.metaKey || event.shiftKey || event.altKey) return;
      if (!(event.target instanceof Element)) return;
      const link = event.target.closest<HTMLAnchorElement>('a[data-image-zoom]');
      const img = link?.querySelector('img');
      const modal = dialog.current;
      if (!link || !img || !modal || typeof modal.showModal !== 'function') return;

      event.preventDefault();
      trigger.current = link;
      setActualSize(false);
      setImage({src: link.href, alt: img.alt});
      modal.showModal();
    }
    document.addEventListener('click', open);
    return () => document.removeEventListener('click', open);
  }, []);

  function close() {
    dialog.current?.close();
  }

  function reset() {
    setImage(null);
    setActualSize(false);
    trigger.current?.focus({preventScroll: true});
    trigger.current = null;
  }

  function toggleSize() {
    setActualSize(value => !value);
    viewport.current?.scrollTo(0, 0);
  }

  return (
    <dialog
      ref={dialog}
      className="image-lightbox"
      aria-label="Просмотр изображения"
      onClose={reset}
      onClick={event => {
        if (event.target === event.currentTarget) close();
      }}
    >
      <div className="image-lightbox-toolbar">
        <button type="button" onClick={toggleSize} aria-pressed={actualSize}>
          {actualSize ? 'По размеру экрана' : 'Оригинальный размер'}
        </button>
        {image && <a href={image.src} target="_blank" rel="noopener noreferrer">Открыть отдельно</a>}
        <button type="button" onClick={close} aria-label="Закрыть изображение">✕</button>
      </div>
      <div ref={viewport} className="image-lightbox-viewport" data-actual-size={actualSize}>
        {image && (
          // eslint-disable-next-line @next/next/no-img-element
          <img src={image.src} alt={image.alt} />
        )}
      </div>
      {image?.alt && <p className="image-lightbox-caption">{image.alt}</p>}
    </dialog>
  );
}
