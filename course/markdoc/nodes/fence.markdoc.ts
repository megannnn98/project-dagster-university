import {Tag, nodes} from '@markdoc/markdoc';
import {CodeBlock} from '../../components';

export const fence = {
  render: CodeBlock,
  attributes: {
    obfuscated: {
      type: Boolean,
    },
    ...nodes.fence.attributes,
  },
  transform(node, config) {
    const attributes = node.transformAttributes(config);
    const {language} = node.children[0].attributes;
    // Markdoc parses Jinja tags inside fenced code. Use its balanced closing
    // tag in source and restore the actual dbt syntax in the rendered example.
    const content = node.attributes.content.replace(
      /({% if is_incremental\(\) %}[\s\S]*?){% \/if %}/g,
      '$1{% endif %}',
    );
    return new Tag(this.render, {...attributes, language}, [content]);
  },
};
