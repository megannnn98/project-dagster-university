import {Tag} from '@markdoc/markdoc';

// Both readings are rendered at build time; CSS selects which one is visible.
export const reading = {
  inline: true,
  render: 'span',
  attributes: {
    mode: {type: String, required: true, matches: ['original', 'simple']},
  },
  transform(node, config) {
    return new Tag('span', {'data-reading-version': node.attributes.mode}, node.transformChildren(config));
  },
};
