// @ts-check

/** @typedef {import('eslint').Rule.RuleModule} RuleModule */

const FUNCTION_TYPES = new Set([
  'FunctionDeclaration',
  'FunctionExpression',
  'ArrowFunctionExpression',
]);

/**
 * @param {any} node
 * @returns {any}
 */
function unwrapChain(node) {
  return node?.type === 'ChainExpression' ? node.expression : node;
}

/**
 * @param {any} member
 * @returns {string | undefined}
 */
function propertyName(member) {
  if (!member || member.type !== 'MemberExpression') return undefined;
  if (!member.computed && member.property?.type === 'Identifier') {
    return member.property.name;
  }
  if (
    member.computed &&
    member.property?.type === 'Literal' &&
    typeof member.property.value === 'string'
  ) {
    return member.property.value;
  }
  return undefined;
}

/**
 * @param {any} node
 * @returns {string | undefined}
 */
function objectName(node) {
  const call = unwrapChain(node);
  if (call?.type !== 'CallExpression') return undefined;
  const callee = unwrapChain(call.callee);
  if (callee?.type !== 'MemberExpression') return undefined;
  const object = unwrapChain(callee.object);
  if (object?.type === 'Identifier') return object.name;
  return propertyName(object);
}

/**
 * @param {any} node
 * @param {string} name
 * @param {Set<string> | undefined} objects
 * @returns {boolean}
 */
function isCallTo(node, name, objects) {
  const call = unwrapChain(node);
  if (call?.type !== 'CallExpression') return false;
  const callee = unwrapChain(call.callee);
  if (callee?.type === 'Identifier') {
    return !objects && callee.name === name;
  }
  if (propertyName(callee) !== name) return false;
  return !objects || objects.has(objectName(call) ?? '');
}

/**
 * `lease.release()` / `lease?.release()` / `lease['release']()`.
 * @param {any} identifier
 * @returns {boolean}
 */
function isReleaseCall(identifier) {
  const member = identifier.parent;
  if (
    member?.type !== 'MemberExpression' ||
    member.object !== identifier ||
    propertyName(member) !== 'release'
  ) {
    return false;
  }
  const call = member.parent;
  return call?.type === 'CallExpression' && call.callee === member;
}

/**
 * True only when the node is inside a `finally` block of the same function.
 * @param {any} node
 * @returns {boolean}
 */
function isInFinally(node) {
  let child = node;
  for (let parent = node.parent; parent; parent = parent.parent) {
    if (FUNCTION_TYPES.has(parent.type)) return false;
    if (parent.type === 'TryStatement' && parent.finalizer === child) {
      return true;
    }
    child = parent;
  }
  return false;
}

/** @type {RuleModule} */
const rule = {
  meta: {
    type: 'problem',
    docs: {
      description:
        'Require leases from acquire() to be released in a finally block',
    },
    messages: {
      missingRelease:
        'Lease from acquire() must be released in a finally block (or use `await using` / runLocked()).',
      releaseOutsideFinally:
        "Lease '{{name}}' is released outside a finally block; release it in finally (or use `await using` / runLocked()).",
      discardedLease:
        'Do not discard the Lease returned by acquire(); release it in a finally block (or use `await using` / runLocked()).',
    },
    schema: [
      {
        type: 'object',
        properties: {
          objectNames: {
            type: 'array',
            items: { type: 'string' },
            uniqueItems: true,
          },
        },
        additionalProperties: false,
      },
    ],
  },

  create(context) {
    const sourceCode = context.sourceCode;
    const configured = context.options[0]?.objectNames;
    const objectNames = Array.isArray(configured)
      ? new Set(configured)
      : undefined;

    return {
      VariableDeclarator(node) {
        if (!node.init || node.init.type !== 'AwaitExpression') return;
        const call = unwrapChain(node.init.argument);
        if (!isCallTo(call, 'acquire', objectNames)) return;

        const declaration = node.parent;
        if (
          declaration?.type === 'VariableDeclaration' &&
          (declaration.kind === 'using' || declaration.kind === 'await using')
        ) {
          return;
        }

        const name =
          node.id.type === 'Identifier'
            ? node.id.name
            : sourceCode.getText(node.id);
        const references = sourceCode
          .getDeclaredVariables(node)
          .flatMap((variable) => variable.references);
        const releaseReferences = references.filter((reference) =>
          isReleaseCall(reference.identifier),
        );

        if (releaseReferences.some((reference) => isInFinally(reference.identifier))) {
          return;
        }

        context.report({
          node: call,
          messageId:
            releaseReferences.length === 0
              ? 'missingRelease'
              : 'releaseOutsideFinally',
          data: { name },
        });
      },

      ExpressionStatement(node) {
        if (node.expression.type !== 'AwaitExpression') return;
        const call = unwrapChain(node.expression.argument);
        if (!isCallTo(call, 'acquire', objectNames)) return;
        context.report({ node: call, messageId: 'discardedLease' });
      },

      CallExpression(node) {
        if (!isCallTo(node, 'acquire', objectNames)) return;
        const awaited = node.parent;
        if (
          awaited?.type !== 'AwaitExpression' ||
          awaited.argument !== node
        ) {
          return;
        }
        const parent = awaited.parent;
        if (
          parent?.type === 'VariableDeclarator' ||
          parent?.type === 'ExpressionStatement'
        ) {
          return;
        }
        context.report({ node, messageId: 'missingRelease' });
      },
    };
  },
};

export default rule;
