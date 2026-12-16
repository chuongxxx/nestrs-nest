'use strict';
require('reflect-metadata');
const {
  Body, Catch, Controller, HttpException, Inject, Injectable, Module, Post,
  Scope, UseGuards, UseInterceptors, UsePipes, BadRequestException, ValidationPipe,
} = require('@nestjs/common');
const { REQUEST, NestFactory } = require('@nestjs/core');
const { map } = require('rxjs/operators');
const validatorPackage = require('class-validator');
const transformerPackage = require('class-transformer');

const lifecycle = [];
class Hooks {
  onModuleInit() { lifecycle.push('init'); }
  onApplicationBootstrap() { lifecycle.push('bootstrap'); }
  onModuleDestroy() { lifecycle.push('destroy'); }
  beforeApplicationShutdown() { lifecycle.push('before-shutdown'); }
  onApplicationShutdown() { lifecycle.push('shutdown'); }
}
Injectable()(Hooks);
class Counter {
  constructor(req) { this.req = req; this.count = 0; }
  tick() { return ++this.count; }
}
Inject(REQUEST)(Counter, undefined, 0);
Injectable({ scope: Scope.REQUEST })(Counter);

const guard = (label, canBlock = false) => ({ canActivate(ctx) {
  const req = ctx.switchToHttp().getRequest();
  req.trace ||= [];
  req.trace.push(label);
  return !(canBlock && req.headers['x-block'] === 'yes');
} });
const interceptor = (label, outer = false) => ({ intercept(ctx, next) {
  const req = ctx.switchToHttp().getRequest();
  req.trace.push(label + ':in');
  return next.handle().pipe(map(result => {
    req.trace.push(label + ':out');
    return outer ? { ...result, trace: req.trace } : result;
  }));
} });
const pipe = label => ({ transform(value) {
  if (typeof value !== 'string') return value;
  if (label === 'parameter' && value.startsWith('reject|')) throw new BadRequestException('pipe rejected');
  return value + '|' + label;
} });
class TraceFilter {
  catch(error, host) {
    const http = host.switchToHttp();
    http.getResponse().status(error.getStatus()).json({
      error: error.getResponse(), trace: http.getRequest().trace,
    });
  }
}
Catch(HttpException)(TraceFilter);
class Input {
  constructor() { this.name = undefined; }
}
validatorPackage.MinLength(3, { message: 'name too short' })(Input.prototype, 'name');
class Endpoints {
  constructor(a, b) { this.a = a; this.b = b; }
  write(name) { this.a.req.trace.push('handler'); return {name, steps: [this.a.tick(), this.b.tick()], same: this.a === this.b}; }
  validated(dto) { return { name: dto.name }; }
}
Inject(Counter)(Endpoints, undefined, 0);
Inject(Counter)(Endpoints, undefined, 1);
Controller('flow')(Endpoints);
UseGuards(guard('class-guard'))(Endpoints);
UseInterceptors(interceptor('class'))(Endpoints);
UsePipes(pipe('class'))(Endpoints);
const write = Object.getOwnPropertyDescriptor(Endpoints.prototype, 'write');
Post()(Endpoints.prototype, 'write', write);
UseGuards(guard('method-guard', true))(Endpoints.prototype, 'write', write);
UseInterceptors(interceptor('method'))(Endpoints.prototype, 'write', write);
UsePipes(pipe('method'))(Endpoints.prototype, 'write', write);
Body('name', pipe('parameter'))(Endpoints.prototype, 'write', 0);
Post('validated')(Endpoints.prototype, 'validated',
  Object.getOwnPropertyDescriptor(Endpoints.prototype, 'validated'));
Reflect.defineMetadata('design:paramtypes', [Input], Endpoints.prototype, 'validated');
Body()(Endpoints.prototype, 'validated', 0);
class Root {}
Module({ providers: [Counter, Hooks], controllers: [Endpoints] })(Root);
async function main() {
  const app = await NestFactory.create(Root, { logger: false, abortOnError: false });
  app.useGlobalGuards(guard('global-guard'));
  app.useGlobalInterceptors(interceptor('global', true));
  app.useGlobalPipes(new ValidationPipe({transform: true, validatorPackage, transformerPackage}), pipe('global'));
  app.useGlobalFilters(new TraceFilter());
  const server = await app.listen(0, '127.0.0.1');
  const root = 'http://127.0.0.1:' + server.address().port;
  let results;
  try {
    results = await Promise.all([
      { path: '/flow', name: 'Ada' },
      { path: '/flow', name: 'Noah' },
      { path: '/flow', name: 'ignore', block: true },
      { path: '/flow', name: 'reject' },
      { path: '/flow/validated', name: 'Ada' },
      { path: '/flow/validated', name: 'ab' },
    ].map(async input => {
      const res = await fetch(root + input.path, {
        method: 'POST', body: JSON.stringify({ name: input.name }),
        headers: { 'content-type': 'application/json', 'x-block': input.block ? 'yes' : 'no' },
      });
      return { ...input, status: res.status, response: await res.json() };
    }));
  } finally {
    await app.close();
  }
  console.log(JSON.stringify({ lifecycle, cases: results }, null, 2));
}
main().catch(error => { console.error(error); process.exitCode = 1; });
