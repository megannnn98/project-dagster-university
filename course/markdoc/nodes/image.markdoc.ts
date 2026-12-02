import {Tag, nodes} from '@markdoc/markdoc';
import {LocalizedScreenshot} from '../../components/LocalizedScreenshot';

export const image = {
  render: LocalizedScreenshot,
  attributes: nodes.image.attributes,
  transform(node, config) {
    const attributes = node.transformAttributes(config);
    const {src} = attributes;
    const basePath = process.env.NEXT_PUBLIC_BASE_PATH || '';
    const imageSrc =
      typeof src === 'string' && src.startsWith('/') && !src.startsWith('//')
        ? basePath + src
        : src;
    return new Tag(this.render, {...attributes, src: imageSrc}, node.transformChildren(config));
  },
};
