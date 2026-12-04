import hashlib, json, threading
from datetime import timedelta
from .enums import *
from .policy import trusted_issuer, evidence_lifetime_ready
from .engine import route_enforcement_change_invalidates_authorization
from .effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref
from .finality import committed, non_committed, inconclusive
from .capabilities import make_capability_snapshot, verify_capability_snapshot, StaticCapabilityProvider, LedgerCapabilityProvider, DEFAULT_CAPABILITY_ISSUER
from .fence import FenceError
from .trust import SystemUTCClock, parse_utc, iso_utc

class AdapterError(RuntimeError): pass

def _canon(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False)

def mutation_payload_digest(value):
    return 'sha256:'+hashlib.sha256(_canon(value).encode()).hexdigest()

class InMemoryDestination:
    """Reference destination with structurally immutable identity and destination-owned lease admission.

    This is still a simulation destination. Once attached to a LocalAdapter, every mutation is governed and
    a valid execution lease is mandatory. No caller-supplied lease verifier/claimer is accepted.
    """
    _PROTECTED_IDENTITY={'_destination','_destination_instance_ref','_is_live','_lease_authority','_governed_mode'}
    def __init__(self, state, delayed_visibility=False, pending=None, tx_seq=0, is_live=False,
                 destination=Destination.HISTORY, destination_instance_ref=None, authoritative_absence=False,
                 finality_source_ref='IN_MEMORY_DESTINATION', versions=None):
        object.__setattr__(self,'_initializing',True)
        object.__setattr__(self,'state',state)
        object.__setattr__(self,'delayed_visibility',bool(delayed_visibility))
        object.__setattr__(self,'pending',{} if pending is None else pending)
        object.__setattr__(self,'tx_seq',int(tx_seq))
        dest=destination if isinstance(destination,Destination) else Destination(destination)
        if not isinstance(is_live,bool): raise ValueError('destination liveness must be explicit bool')
        object.__setattr__(self,'_destination',dest)
        object.__setattr__(self,'_destination_instance_ref',destination_instance_ref or f'{dest.value}:in-memory:reference')
        object.__setattr__(self,'_is_live',is_live)
        object.__setattr__(self,'authoritative_absence',bool(authoritative_absence))
        object.__setattr__(self,'finality_source_ref',finality_source_ref)
        object.__setattr__(self,'versions',{} if versions is None else versions)
        object.__setattr__(self,'_lease_authority',None)
        object.__setattr__(self,'_governed_mode',False)
        object.__setattr__(self,'_mutation_lock',threading.RLock())
        object.__setattr__(self,'_initializing',False)

    def __setattr__(self,name,value):
        if not getattr(self,'_initializing',False) and name in self._PROTECTED_IDENTITY:
            raise AttributeError('destination identity/governance binding is immutable after construction/binding')
        if name in {'destination','destination_instance_ref','is_live','governed_mode','lease_authority'}:
            raise AttributeError('destination identity/governance properties are read-only')
        object.__setattr__(self,name,value)

    @property
    def destination(self): return self._destination
    @property
    def destination_instance_ref(self): return self._destination_instance_ref
    @property
    def is_live(self): return self._is_live
    @property
    def governed_mode(self): return self._governed_mode
    @property
    def lease_authority(self): return self._lease_authority

    def _bind_governance_authority_once(self, ledgers):
        existing=self._lease_authority
        if existing is not None and existing is not ledgers:
            raise AdapterError('destination already bound to a different lease authority')
        if existing is None:
            object.__setattr__(self,'_lease_authority',ledgers)
            object.__setattr__(self,'_governed_mode',True)

    def read_preconditions(self, subject):
        return {'subject_version': int(self.versions.get(subject,1))}

    def conditional_write(self, subject, payload_identity, value, *, expected_preconditions, execution_lease_ref=None):
        with self._mutation_lock:
            current=self.read_preconditions(subject)
            if current != dict(expected_preconditions): raise AdapterError('destination precondition/CAS mismatch')
            if self._governed_mode or self._is_live:
                if self._lease_authority is None: raise AdapterError('governed destination lacks immutable lease authority')
                if not execution_lease_ref: raise AdapterError('governed destination mutation requires execution lease')
                self._lease_authority.claim_execution_lease(
                    execution_lease_ref,
                    actual_destination=self._destination,
                    actual_destination_instance_ref=self._destination_instance_ref,
                    actual_destination_is_live=self._is_live,
                    actual_subject=subject,
                    actual_payload_identity=payload_identity,
                    actual_operation_payload_digest=mutation_payload_digest(value),
                    actual_preconditions=current,
                )
            self.tx_seq += 1; tx=f'tx:{self.tx_seq}'
            if self.delayed_visibility: self.pending[subject]=(payload_identity,value,tx)
            else: self.state[subject]=(payload_identity,value,tx)
            self.versions[subject]=current['subject_version']+1
            return tx

    def write(self, subject, payload_identity, value):
        if self._governed_mode or self._is_live:
            raise AdapterError('direct governed write bypass is forbidden')
        return self.conditional_write(subject,payload_identity,value,expected_preconditions=self.read_preconditions(subject))

    def flush(self): self.state.update(self.pending); self.pending.clear()
    def read(self, subject): return self.state.get(subject)
    def committed_receipt(self, subject, expected_value, *, route_id, authority_instance_ref, semantic_identity_ref,
                          reservation_epoch_ref, issuer_ref='DESTINATION_FINALITY_LOCAL', transaction_ref=None):
        observed=self.read(subject)
        tx=transaction_ref or (observed[2] if observed and observed[1]==expected_value else None)
        if not tx: return inconclusive(route_id,f'no-commit-receipt:{subject}',authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=reservation_epoch_ref,issuer_ref=issuer_ref,
            observation_ref=f'write-ack-missing:{subject}')
        return committed(route_id,f'commit:{tx}',authority_instance_ref=authority_instance_ref,
          semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=reservation_epoch_ref,
          destination_transaction_ref=tx,issuer_ref=issuer_ref,observation_ref=f'write-ack:{tx}')
    def finality(self, subject, expected_value, *, route_id='local', authority_instance_ref=None,
                 semantic_identity_ref=None, reservation_epoch_ref=None, issuer_ref='DESTINATION_FINALITY_LOCAL'):
        observed=self.read(subject)
        if observed and observed[1]==expected_value:
            return committed(route_id,f'readback:{subject}',authority_instance_ref=authority_instance_ref,
              semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=reservation_epoch_ref,
              destination_transaction_ref=observed[2],issuer_ref=issuer_ref,observation_ref=f'state:{subject}:{observed[2]}')
        if self.authoritative_absence:
            return non_committed(route_id,f'authoritative-absence:{subject}',authoritative=True,
              authority_instance_ref=authority_instance_ref,semantic_identity_ref=semantic_identity_ref,
              reservation_epoch_ref=reservation_epoch_ref,issuer_ref=issuer_ref,observation_ref=f'authoritative-absence:{subject}')
        return inconclusive(route_id,f'weak-absence:{subject}',authority_instance_ref=authority_instance_ref,
          semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=reservation_epoch_ref,
          issuer_ref=issuer_ref,observation_ref=f'weak:{subject}')
    def verify_finality_evidence(self, evidence, *, subject, expected_value):
        if evidence.route_id != self._destination.value: return False
        if evidence.finality_status==FinalityStatus.COMMITTED:
            observed=self.read(subject)
            return bool(observed and observed[1]==expected_value and evidence.destination_transaction_ref==observed[2]
                        and evidence.observation_ref in {f'state:{subject}:{observed[2]}',f'write-ack:{observed[2]}'})
        if evidence.finality_status==FinalityStatus.NON_COMMITTED:
            return bool(self.authoritative_absence and self.read(subject) is None
                        and evidence.observation_ref==f'authoritative-absence:{subject}')
        return False

class LocalAdapter:
    def __init__(self, adapter_id, destination, ledgers, *, capability_provider=None, trusted_capability_issuers=None,
                 trusted_issuers=None, effect_defaults=None, finality_issuer='DESTINATION_FINALITY_LOCAL',
                 capability_fence=None, clock=None, test_mode=None, execution_lease_ttl_seconds=2):
        self.adapter_id=adapter_id; self.destination=destination; self.ledgers=ledgers
        from .ledgers import LocalLedgers
        if type(ledgers) is not LocalLedgers: raise AdapterError('adapter requires exact sealed LocalLedgers trust boundary')
        self.test_mode=ledgers.test_mode if test_mode is None else bool(test_mode)
        if self.test_mode != ledgers.test_mode: raise AdapterError('adapter/ledger test-mode mismatch is forbidden')
        if not self.test_mode and not ledgers.sealed_runtime_bound: raise AdapterError('non-test adapter requires sealed bootstrap-bound ledger')
        if not self.test_mode and clock is not None: raise AdapterError('non-test adapter time authority is ledger-owned and cannot be injected')
        self.clock=clock or ledgers.clock
        if not self.test_mode and self.clock is not ledgers.clock: raise AdapterError('non-test adapter and ledger must share one trusted time authority')
        if self.test_mode and clock is not None and ledgers.clock is not clock:
            raise AdapterError('test adapter and ledger clocks must be identical at the mutation boundary')
        self.capability_provider=capability_provider or StaticCapabilityProvider(make_capability_snapshot(
          capability_epoch='cap:reference:mediated:1',enforcement_level=EnforcementLevel.MEDIATED,
          trusted_core_occluded=False,destination_occluded=False,ledger_failure_domain_ok=True,
          semantic_equivalence_defined=True,destination_effect_survival_until='2030-01-01T00:00:00.000000Z',
          durability_profile_version='1',valid_until='2032-01-01T00:00:00.000000Z'))
        default_caps={DEFAULT_CAPABILITY_ISSUER} | ({'TEST_CAPABILITY_AUTHORITY'} if self.test_mode else set())
        self.trusted_capability_issuers=set(trusted_capability_issuers or default_caps)
        if not self.test_mode and 'TEST_CAPABILITY_AUTHORITY' in self.trusted_capability_issuers: raise AdapterError('test capability authority forbidden outside test mode')
        self.trusted_issuers=set(trusted_issuers or {'TAM_LOCAL'}); self.effect_defaults=effect_defaults or {}
        self.finality_issuer=finality_issuer; self.capability_fence=capability_fence; self.execution_lease_ttl_seconds=max(1,int(execution_lease_ttl_seconds))
        binder=getattr(self.destination,'_bind_governance_authority_once',None)
        if callable(binder): binder(self.ledgers)
        elif getattr(self.destination,'is_live',False): raise AdapterError('live destination must own a lease-admission authority')
        if getattr(self.destination,'is_live',False) and self.test_mode:
            # A test ledger may model a live route only as a fenced simulation; it never becomes a production route.
            if self.capability_fence is None: raise AdapterError('test-mode live simulation requires explicit capability fence')
            try:
                self.capability_fence.assert_live_allowed(self.destination.destination)
                self.ledgers.register_route_admission(self.destination.destination.value,self.destination.destination_instance_ref,source_ref='TEST_CAPABILITY_FENCE')
            except FenceError:
                pass

    def _destination_identity(self):
        if not hasattr(self.destination,'destination'): raise AdapterError('destination identity is not explicitly classified')
        try: dest=self.destination.destination if isinstance(self.destination.destination,Destination) else Destination(self.destination.destination)
        except Exception as e: raise AdapterError('destination identity is invalid') from e
        if not hasattr(self.destination,'is_live') or not isinstance(self.destination.is_live,bool):
            raise AdapterError('destination liveness classification is unknown')
        return dest

    def _require_controlled_capability_for_live_route(self):
        if self.destination.is_live:
            if not isinstance(self.capability_provider,LedgerCapabilityProvider) or type(self.capability_provider.ledgers) is not type(self.ledgers) or self.capability_provider.ledgers is not self.ledgers:
                raise AdapterError('every real/live route requires this adapter ledger-backed measured capability source')

    def current_capability(self):
        self._require_controlled_capability_for_live_route()
        snap=self.capability_provider.current_snapshot(); now=self.ledgers.clock.now()
        if not verify_capability_snapshot(snap,trusted_issuers=self.trusted_capability_issuers,now=now):
            raise AdapterError('capability snapshot failed verification or commit-time freshness')
        return snap

    def validate_autonomous(self, auth=None):
        snap=self.current_capability()
        if not self.test_mode and (not isinstance(self.capability_provider,LedgerCapabilityProvider) or type(self.capability_provider.ledgers) is not type(self.ledgers) or self.capability_provider.ledgers is not self.ledgers):
            raise AdapterError('autonomous execution requires this adapter ledger-backed measured-capability store')
        if snap.enforcement_level!=EnforcementLevel.HARD_ENFORCED or not snap.trusted_core_occluded or not snap.destination_occluded or not snap.ledger_failure_domain_ok or not snap.semantic_equivalence_defined:
            raise AdapterError('route not autonomous HARD_ENFORCED')
        if auth is not None: self._validate_capability_binding(auth,snap)
        return True

    def _validate_capability_binding(self, auth, snap):
        if auth.capability_snapshot_ref != snap.snapshot_ref or auth.capability_epoch != snap.capability_epoch:
            raise AdapterError('capability snapshot changed since adjudication')
        if auth.durability_profile_version != snap.durability_profile_version:
            raise AdapterError('durability profile changed since adjudication')
        if route_enforcement_change_invalidates_authorization(auth.route_enforcement_snapshot,snap.enforcement_level):
            raise AdapterError('route enforcement changed since adjudication')
        now=self.ledgers.clock.now()
        if not evidence_lifetime_ready(auth.dedupe_evidence_valid_until,now=now,
            destination_effect_survival_until=snap.destination_effect_survival_until,
            safety_margin_seconds=snap.safety_margin_seconds):
            raise AdapterError('replay evidence lifetime no longer covers destination survival horizon')

    def _load_authorization(self, authorization_id):
        if not isinstance(authorization_id,str):
            raise AdapterError('execute/reconcile requires authorization_id; caller objects are not authoritative')
        return self.ledgers.authorization_record(authorization_id)

    def _bind_destination(self, auth):
        actual=self._destination_identity()
        if actual != auth.destination: raise AdapterError('physical adapter destination does not match authorization destination')
        actual_instance=getattr(self.destination,'destination_instance_ref',None)
        if not actual_instance or actual_instance!=auth.destination_instance_ref: raise AdapterError('physical destination instance does not match authorization')
        if getattr(self.destination,'lease_authority',self.ledgers) is not self.ledgers:
            raise AdapterError('destination lease authority does not match adapter ledger')
        self._require_controlled_capability_for_live_route()
        return actual

    def _trusted_preconditions(self, auth):
        reader=getattr(self.destination,'read_preconditions',None)
        if not callable(reader): raise AdapterError('destination lacks trusted precondition observation interface')
        current=reader(auth.governed_subject)
        if not isinstance(current,dict): raise AdapterError('trusted precondition observation malformed')
        for k,v in auth.precondition_snapshot.items():
            if current.get(k)!=v: raise AdapterError('stale trusted destination precondition')
        return dict(current)

    def _validate_authorization(self, auth, *, payload_identity, value, operation='SET', effect_parameters=None):
        if not trusted_issuer(auth,self.trusted_issuers): raise AdapterError('untrusted authorization issuer')
        if not auth.issuer_proof_ref: raise AdapterError('authorization lacks trusted decision proof')
        snap=self.current_capability(); self._validate_capability_binding(auth,snap)
        now=self.ledgers.clock.now()
        if auth.expires_at and now >= parse_utc(auth.expires_at): raise AdapterError('authorization expired at execution boundary')
        if payload_identity != auth.payload_identity: raise AdapterError('payload identity mismatch')
        if mutation_payload_digest(value) != auth.operation_payload_digest: raise AdapterError('authorized operation payload digest mismatch')
        params=effect_parameters if effect_parameters is not None else {'value':value}
        computed_key=canonical_semantic_effect_key(auth.destination,auth.governed_subject,operation,params,
          defaults=self.effect_defaults,version=auth.canonical_effect_version)
        if computed_key != auth.semantic_effect_key: raise AdapterError('semantic effect key mismatch')
        mapped=self.ledgers.semantic_identity_for_key(auth.destination.value,auth.canonical_effect_version,computed_key)
        if mapped != auth.semantic_identity_ref: raise AdapterError('semantic identity lineage mismatch')
        current_identity=canonical_semantic_identity_ref(auth.destination,auth.governed_subject,operation,params,defaults=self.effect_defaults)
        if current_identity != auth.semantic_identity_ref: raise AdapterError('semantic identity mismatch')
        if auth.effect_kind==EffectKind.COMPENSATION and not auth.compensation_target_ref: raise AdapterError('unbound compensation authority')

    def _enforce_live_fence(self, destination):
        if not self.destination.is_live: return
        if self.capability_fence is None: raise AdapterError('live destination cannot open without capability fence')
        try: self.capability_fence.assert_live_allowed(destination)
        except FenceError as e: raise AdapterError(str(e)) from e

    def _mutation_boundary_recheck(self, auth, expected_preconditions, value):
        snap=self.current_capability(); self._validate_capability_binding(auth,snap)
        now=self.ledgers.clock.now()
        if auth.expires_at and now >= parse_utc(auth.expires_at): raise AdapterError('authorization expired before destination mutation')
        current=self._trusted_preconditions(auth)
        if current != expected_preconditions: raise AdapterError('destination precondition changed before mutation')
        deadline=now+timedelta(seconds=self.execution_lease_ttl_seconds)
        if auth.expires_at: deadline=min(deadline,parse_utc(auth.expires_at))
        deadline=min(deadline,parse_utc(snap.valid_until))
        if deadline<=now: raise AdapterError('no valid execution lease interval remains')
        lease=self.ledgers.mint_execution_lease(
            auth.authorization_id,valid_until=iso_utc(deadline),destination_is_live=self.destination.is_live,
            expected_preconditions=expected_preconditions)
        return snap,lease

    def execute(self, authorization_id, *, payload_identity, value, current_preconditions=None, autonomous=False,
                operation='SET', effect_parameters=None, simulate_timeout_after_commit=False,
                simulate_crash_after_reserve=False):
        auth=self._load_authorization(authorization_id)
        self._bind_destination(auth)
        if autonomous: self.validate_autonomous(auth)
        self._validate_authorization(auth,payload_identity=payload_identity,value=value,operation=operation,effect_parameters=effect_parameters)
        expected_preconditions=self._trusted_preconditions(auth)
        self._enforce_live_fence(auth.destination)
        epoch=self.ledgers.reserve_effect(auth.authorization_id, auth.attempt_id)
        if simulate_crash_after_reserve:
            self.ledgers.mark_uncertain(auth.authorization_id); return 'RESERVED_UNCERTAIN'
        try:
            snap,lease=self._mutation_boundary_recheck(auth,expected_preconditions,value)
            writer=getattr(self.destination,'conditional_write',None)
            if not callable(writer): raise AdapterError('destination lacks conditional-write/CAS primitive')
            tx=writer(auth.governed_subject,payload_identity,value,expected_preconditions=expected_preconditions,execution_lease_ref=lease)
        except Exception:
            self.ledgers.mark_uncertain(auth.authorization_id)
            raise
        if simulate_timeout_after_commit:
            self.ledgers.mark_uncertain(auth.authorization_id); return 'RESERVED_UNCERTAIN'
        receipt=self.destination.committed_receipt(auth.governed_subject,value,route_id=auth.destination.value,
          authority_instance_ref=auth.authority_instance_ref,semantic_identity_ref=auth.semantic_identity_ref,
          reservation_epoch_ref=epoch,issuer_ref=self.finality_issuer,transaction_ref=tx)
        verifier=getattr(self.destination,'verify_finality_evidence',None)
        if not callable(verifier) or not verifier(receipt,subject=auth.governed_subject,expected_value=value):
            self.ledgers.mark_uncertain(auth.authorization_id); raise AdapterError('destination finality receipt failed authoritative verification')
        self.ledgers.consume(auth.authorization_id,receipt); return 'COMMITTED'

    def reconcile_uncertain(self, authorization_id, *, expected_value):
        auth=self._load_authorization(authorization_id); self._bind_destination(auth)
        epoch=self.ledgers.current_reservation_epoch(auth.authorization_id)
        evidence=self.destination.finality(auth.governed_subject,expected_value,route_id=auth.destination.value,
          authority_instance_ref=auth.authority_instance_ref,semantic_identity_ref=auth.semantic_identity_ref,
          reservation_epoch_ref=epoch,issuer_ref=self.finality_issuer)
        verifier=getattr(self.destination,'verify_finality_evidence',None)
        if not callable(verifier) or not verifier(evidence,subject=auth.governed_subject,expected_value=expected_value):
            return GovernanceState.BLOCKED_STABLE
        if evidence.finality_status==FinalityStatus.COMMITTED and evidence.authoritative:
            self.ledgers.consume(auth.authorization_id,evidence); return GovernanceState.COMPLETE
        if evidence.finality_status==FinalityStatus.NON_COMMITTED and evidence.authoritative:
            self.ledgers.release(auth.authorization_id,evidence); return GovernanceState.ACTIVE_PENDING
        return GovernanceState.BLOCKED_STABLE

    def execute_compensation(self, authorization_id, *, payload_identity, value, current_preconditions=None, autonomous=False,
                             effect_parameters=None, simulate_timeout_after_commit=False, simulate_crash_after_reserve=False):
        auth=self._load_authorization(authorization_id)
        if auth.effect_kind!=EffectKind.COMPENSATION: raise AdapterError('compensation requires compensation authorization')
        return self.execute(authorization_id,payload_identity=payload_identity,value=value,current_preconditions=current_preconditions,
          autonomous=autonomous,operation='COMPENSATE',effect_parameters=effect_parameters,
          simulate_timeout_after_commit=simulate_timeout_after_commit,simulate_crash_after_reserve=simulate_crash_after_reserve)
