'use strict';
// Run with @nestjs/{common,core,platform-express} pinned to 12.6.3.
// Save stdout in packages/core/tests/fixtures/core_http_parity.json.
require('reflect-metadata');
const {
  BadRequestException, Body, Catch, Controller, HttpException,
  Module, NotFoundException, Post,
} = require('@nestjs/common');
const { BaseExceptionFilter, NestFactory } = require('@nestjs/core');

class ParserController {
  parse(value) { return value; }
}
Controller()(ParserController);
Post('parse')(ParserController.prototype, 'parse',
  Object.getOwnPropertyDescriptor(ParserController.prototype, 'parse'));
Body()(ParserController.prototype, 'parse', 0);

class Root {}
Module({ controllers: [ParserController] })(Root);
function mark(Type, name, adapter) {
  class TypedFilter extends BaseExceptionFilter {
    catch(error, host) {
      host.switchToHttp().getResponse().setHeader('x-parity-filter', name);
      return super.catch(error, host);
    }
  }
  Catch(Type)(TypedFilter);
  return new TypedFilter(adapter);
}

async function main() {
  const app = await NestFactory.create(Root, { logger: false, abortOnError: false });
  const adapter = app.getHttpAdapter();
  app.useGlobalFilters(
    mark(HttpException, 'HttpException', adapter),
    mark(BadRequestException, 'BadRequestException', adapter),
    mark(NotFoundException, 'NotFoundException', adapter)
  );
  const server = await app.listen(0, '127.0.0.1');
  const address = 'http://127.0.0.1:' + server.address().port;
  try {
    const inputs = [
      { method: 'POST', path: '/parse', request: '{"name":"Ada"}' },
      { method: 'POST', path: '/parse', request: '{' },
      { method: 'POST', path: '/parse', request: '[' },
      { method: 'POST', path: '/parse', request: '{"name":' },
      { method: 'POST', path: '/parse', request: '{\n  name:1}' },
      { method: 'POST', path: '/parse', request: '{"é":1,}' },
      { method: 'POST', path: '/parse', request: '{"🚀":1,}' },
      { method: 'POST', path: '/parse', request: '[]x' },
      { method: 'POST', path: '/parse', request: '{"name":"x' },
      { method: 'POST', path: '/parse', request: '{"name" 1}' },
      { method: 'POST', path: '/parse', request: '{"name":1 x}' },
      { method: 'GET', path: '/absent?key=one' },
      { method: 'POST', path: '/parse', request: '{}', charset: 'iso-8859-1' },
    ];
    const result = await Promise.all(inputs.map(async input => {
      const response = await fetch(address + input.path, {
        method: input.method,
        body: input.request,
        headers: input.request ? {
          'content-type': 'application/json' + (input.charset ? '; charset=' + input.charset : ''),
        } : {},
      });
      return {
        ...input,
        status: response.status,
        filter: response.headers.get('x-parity-filter'),
        response: await response.json(),
      };
    }));
    console.log(JSON.stringify(result, null, 2));
  } finally {
    await app.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
