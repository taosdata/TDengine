import React from 'react';
import Link from '@docusaurus/Link';
import {Redirect, useLocation} from '@docusaurus/router';
import {useDocsData, useDocsVersion} from '@docusaurus/plugin-content-docs/client';

export default function LegacyRedirect({docId, fragments = {}, children}) {
  const {pluginId, version} = useDocsVersion();
  const data = useDocsData(pluginId);
  const currentVersion = data.versions.find(item => item.name === version);
  const location = useLocation();
  let fragment = location.hash.slice(1);
  try {
    fragment = decodeURIComponent(fragment);
  } catch {
    // Preserve malformed fragments rather than interrupting navigation.
  }
  const mapped = Object.prototype.hasOwnProperty.call(fragments, fragment)
    ? fragments[fragment]
    : [docId, location.hash];
  const destination = currentVersion.docs.find(doc => doc.id === mapped[0]);
  if (!destination) {
    throw new Error(`Legacy redirect destination not found: ${mapped[0]}`);
  }
  const target = destination.path + location.search + mapped[1];
  return (
    <>
      <Redirect to={target} />
      <p><Link to={target}>{children}</Link></p>
    </>
  );
}
