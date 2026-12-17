import { readConfig } from './config';
import { openDatabase } from './database';

const direction = process.argv[2];
if (direction !== 'up' && direction !== 'down') throw new Error('Use up or down');
const database = await openDatabase(readConfig());
try {
  const migrator = database.getMigrator();
  if (direction === 'up') await migrator.up();
  else await migrator.down();
} finally {
  await database.close(true);
}
