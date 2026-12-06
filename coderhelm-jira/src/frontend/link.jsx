// The "Link my CoderHelm account" action, in Jira's own UI Kit: a field for
// the code from CoderHelm's For you page and one button. The resolver
// (src/link.js) does the work; this only shows what it says.

import React, { useState } from "react";
import ForgeReconciler, { Box, Button, Form, FormFooter, FormSection, Label, SectionMessage, Stack, Text, Textfield, useForm } from "@forge/react";
import { invoke, view } from "@forge/bridge";

function LinkAccount() {
  const { handleSubmit, register, getFieldId } = useForm();
  const [result, setResult] = useState(null);
  const [busy, setBusy] = useState(false);

  const link = async (data) => {
    setBusy(true);
    try {
      setResult(await invoke("linkAccount", { code: data.code }));
    } catch (e) {
      setResult({ ok: false, message: "CoderHelm couldn't be reached. Try again in a minute." });
    } finally {
      setBusy(false);
    }
  };

  return (
    <Stack space="space.200">
      <Text>
        Paste the code from CoderHelm's For you page (Connect Jira). CoderHelm then knows this Jira account is yours and shows your sprint there. Only your account id is sent, never your name or email.
      </Text>
      {result ? (
        <SectionMessage appearance={result.ok ? "success" : "error"}>
          <Text>{result.message}</Text>
        </SectionMessage>
      ) : null}
      {result && result.ok ? (
        <Button onClick={() => view.close()}>Close</Button>
      ) : (
        <Form onSubmit={handleSubmit(link)}>
          <FormSection>
            <Label labelFor={getFieldId("code")}>Code</Label>
            <Box>
              <Textfield {...register("code", { required: true })} placeholder="ABCD-EFGH-JKMN-PQRS" autoComplete="off" />
            </Box>
          </FormSection>
          <FormFooter>
            <Button appearance="subtle" onClick={() => view.close()}>
              Cancel
            </Button>
            <Button appearance="primary" type="submit" isDisabled={busy}>
              {busy ? "Linking..." : "Link my account"}
            </Button>
          </FormFooter>
        </Form>
      )}
    </Stack>
  );
}

ForgeReconciler.render(
  <React.StrictMode>
    <LinkAccount />
  </React.StrictMode>,
);
