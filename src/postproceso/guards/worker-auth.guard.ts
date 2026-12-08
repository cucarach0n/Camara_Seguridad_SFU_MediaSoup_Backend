import {
  Injectable,
  CanActivate,
  ExecutionContext,
  UnauthorizedException,
  ServiceUnavailableException,
} from '@nestjs/common';
import * as crypto from 'crypto';

@Injectable()
export class WorkerAuthGuard implements CanActivate {
  private hashSecret(value: string): Buffer {
    return crypto.createHash('sha256').update(value, 'utf8').digest();
  }

  canActivate(context: ExecutionContext): boolean {
    const expectedKey = (process.env.POSTPROCESO_WORKER_API_KEY || '').trim();
    if (!expectedKey) {
      throw new ServiceUnavailableException(
        'POSTPROCESO_WORKER_API_KEY no está configurada en el servidor.',
      );
    }

    const req = context.switchToHttp().getRequest();
    const headerKey = req.headers['x-worker-key'];
    let provided = Array.isArray(headerKey) ? headerKey[0] : headerKey;

    if (!provided && typeof req.headers['authorization'] === 'string') {
      const authHeader = req.headers['authorization'].trim();
      if (authHeader.toLowerCase().startsWith('bearer ')) {
        provided = authHeader.slice(7).trim();
      }
    }

    if (!provided || typeof provided !== 'string') {
      throw new UnauthorizedException('Falta cabecera X-Worker-Key');
    }

    const providedHash = this.hashSecret(provided.trim());
    const expectedHash = this.hashSecret(expectedKey);

    if (!crypto.timingSafeEqual(providedHash, expectedHash)) {
      throw new UnauthorizedException('X-Worker-Key inválida');
    }

    return true;
  }
}
