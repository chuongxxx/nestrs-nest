'use strict';
// Requires @nestjs/common@12.6.3, class-validator@0.14.3 and class-transformer@0.5.1.
require('reflect-metadata');
const { ValidationPipe } = require('@nestjs/common');
const validatorPackage = require('class-validator');
const transformerPackage = require('class-transformer');

class UserDto {}
validatorPackage.MinLength(5, { message: 'name too short' })(UserDto.prototype, 'name');
validatorPackage.Contains('x', { message: 'name must contain x' })(UserDto.prototype, 'name');
validatorPackage.IsEmail({}, { message: 'invalid email' })(UserDto.prototype, 'email');

async function main() {
  const pipe = new ValidationPipe({
    transform: true, errorFormat: 'grouped', stopAtFirstError: true,
    validatorPackage, transformerPackage,
  });
  try {
    await pipe.transform({ name: 'abc', email: 'xyz' }, { type: 'body', metatype: UserDto });
    throw new Error('Fixture unexpectedly passed validation');
  } catch (error) {
    if (error.getStatus?.() !== 400) throw error;
    console.log(JSON.stringify(error.getResponse(), null, 2));
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
