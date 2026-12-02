// Search indexer: profile / company / job events -> Elasticsearch (people, companies, jobs).
import { config } from '../shared/config.js';
import { consume, es } from '../shared/clients.js';

await consume('indexer', [config.topics.profiles, config.topics.jobs], async (e) => {
  if (e.type === 'PROFILE_UPSERTED') {
    await es('PUT', `/people/_doc/${e.user_id}`, { name: e.name, handle: e.handle, headline: e.headline, company: e.company, school: e.school, skills: e.skills.join(' '), location: e.location });
  } else if (e.type === 'COMPANY_CREATED') {
    await es('PUT', `/companies/_doc/${e.company_id}`, { name: e.name, industry: e.industry });
  } else if (e.type === 'JOB_POSTED') {
    await es('PUT', `/jobs/_doc/${e.job_id}`, { title: e.title, description: e.description, company: e.company, skills: e.skills, location: e.location, remote: e.remote, min_years: e.min_years, created_at: e.created_at });
  }
}, { concurrency: 3 });
console.log('[indexer] consuming profiles, jobs');
