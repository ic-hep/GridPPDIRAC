'''
MultiIAMService

Drop-in replacement for MultiVOMSService, backed by INDIGO IAM (SCIM)
instead of the legacy VOMS suds/SOAP admin endpoints.

It exposes exactly the same five-method duck-type interface that
GridPPDIRAC.ConfigurationSystem.private.UsersAndGroupsAPI relies on:

    vos                                          -> list of VO names
    admGetVOName(vo)                             -> S_OK('/<vo>')
    admListMembers(vo)                           -> S_OK([{DN, mail, ...}])
    admListRoles(vo)                             -> S_OK(['Role=admin', ...])
    admListUsersWithRole(vo, group, role)        -> S_OK([{DN, mail, ...}])
    getSuspendedMembers(vo)                      -> [dn, ...]

so that UsersAndGroupsAPI.update_usersandgroups() runs *unchanged* —
the only difference is where the data comes from.

Semantic notes / differences from the VOMS backend:

* Auth: each VO needs an IAM IdProvider configured in the CS (as
  upstream IAMService requires). The admin group selects that IdProvider;
  because no username is supplied, TokenManager requests a client-
  credentials token using its default client_id/client_secret, with the
  scim:read scope. No stored user refresh token is used. A VO whose token
  or IdProvider is unavailable is treated like a "dead" VOMS server in
  the API: skipped, its groups left untouched.

* Directory of record: IAM is the source of truth for both membership
  and suspension. We deliberately do NOT consult any VOMS gridmap
  endpoint (that would leak VOMS back in), so "suspended" means IAM
  user.active == False. Users with no certificate/DN in IAM never
  appear in admListMembers() and are silently ignored, per design.

* Roles: IAM groups carry a 'voms.role' label; admListRoles() returns
  the role part ('Role=<name>') and admListUsersWithRole() filters on
  membership of the matching '<voName>/<role>' group. This mirrors how
  upstream IAMService derives voms-style roles.

This module only imports DIRAC client utilities; it performs no work at
import time.
'''
from DIRAC import gConfig, gLogger, S_OK, S_ERROR
from DIRAC.ConfigurationSystem.Client.Helpers.Registry import getVOOption
from DIRAC.FrameworkSystem.Client.TokenManagerClient import gTokenManager
from DIRAC.Core.Security.IAMService import IAMService


class MultiIAMService(object):
    '''
    Multiple-VO IAM service with the MultiVOMSService interface
    '''
    def __init__(self):
        '''Initialise per-VO IAMService clients.

        VOs are taken from the existing /Registry/VOMS/URLs section (the
        deployment's list of VOs to sync); the IAM endpoint for each is
        discovered from its IdProvider by upstream IAMService.
        '''
        self.__iamClients = {}
        self.__vos = []
        self.__roleStrings = {}  # vo -> set of 'Role=<r>' implemented by IAM
        self.__userCache = {}    # vo -> {dn: entry}, filled on first read

        result = gConfig.getSections('/Registry/VO')
        if not result['OK']:
            raise Exception(result['Message'])
        candidate_vos = result['Value']

        for vo in candidate_vos:
            # skip VOs that do not have SyncProvider set
            if (idPName := gConfig.getValue(f"/Registry/VO/{vo}/SyncProvider", None)) is None:
                continue
            ## Token with scim:read, minted using the default OAuth client
            ## of the IdProvider selected via this VO's admin group. With no
            ## username, this uses client_credentials, not a stored refresh
            ## token. The admin-group selection follows VOMS2CSAgent; the
            ## group also contributes any scopes configured on that group.
            # deleteme:voAdminGroup = getVOOption(vo, 'VOAdminGroup',
            #                           getVOOption(vo, 'DefaultGroup'))
            print(idPName)
            print("ARRRRRRGGGGGGGGGGH")

            result = gTokenManager.getToken(identityProvider=idPName,
                                            username=None,
                                            requiredTimeLeft=3600,
                                            scope=['scim:read'])
            print(result)
            if not result['OK']:
                gLogger.warn('No scim:read token for vo %s, skipping: %s'
                             % (vo, result.get('Message')))
                continue
            try:
                iam = IAMService(result['Value']['access_token'], vo=vo, idProviderKeyname="SyncProvider")
                print(iam)
            except Exception as e:
                gLogger.warn('Could not setup IAMService for vo %s '
                             '(IdProvider configured?), skipping: %s' % (vo, e))
                continue
            self.__iamClients[vo] = iam
            self.__vos.append(vo)

        if not self.__iamClients:
            raise RuntimeError("Couldn't setup ANY IAM clients")

    @property
    def vos(self):
        '''Return list of VOs with a working IAM client'''
        return self.__vos

    @property
    def serviceName(self):
        return "IAM"

    def _users(self, vo):
        '''Return (usersDict, errorResult) for a VO.

        The full {dn: entry} dict is cached after the first successful
        fetch so that the five interface methods called per VO per agent
        cycle result in a single pair of SCIM dumps (Users + Groups).
        '''
        if vo in self.__userCache:
            return self.__userCache[vo], None
        result = self.__iamClients[vo].getUsers()
        if not result['OK']:
            return None, result
        users = result['Value']['Users']  # {dn: entry}
        self.__userCache[vo] = users
        return users, None

    def admGetVOName(self, vo):
        '''Get VO name -- always '/<vo>' for IAM (community name)'''
        return S_OK('/%s' % vo)

    def admListMembers(self, vo):
        '''List VO members as [{DN, mail, ...}] (all IAM users w/ certs)'''
        users, err = self._users(vo)
        if users is None:
            return err
        members = []
        for dn, entry in users.items():
            u = {'DN': dn}
            if entry.get('mail'):
                u['mail'] = entry['mail']
            members.append(u)
        return S_OK(members)

    def getSuspendedMembers(self, vo):
        '''Return list of suspended member DNs (IAM active == False).

        Mirrors MultiVOMSService's "members minus gridmap-valid-users" set:
        it returns *only* suspended DNs, which the API then excludes when
        granting groups.
        '''
        users, err = self._users(vo)
        if users is None:
            gLogger.warn('getSuspendedMembers: could not list users for '
                         '%s, treating none as suspended' % vo)
            return []
        return [dn for dn, entry in users.items() if entry.get('suspended')]

    def _list_roles(self, vo):
        '''Return set of 'Role=<r>' strings implemented by this VO's IAM,
        cached after first computation.'''
        if vo in self.__roleStrings:
            return self.__roleStrings[vo]
        roles = set()
        users, err = self._users(vo)
        if users is None:
            self.__roleStrings[vo] = roles
            return roles
        for entry in users.values():
            for role in entry.get('Roles', []):  # '/<vo>/Role=<r>' / '/<vo>'
                if '/Role=' in role:
                    roles.add('Role=%s' % role.rsplit('/Role=', 1)[1])
        self.__roleStrings[vo] = roles
        return roles

    def admListRoles(self, vo):
        '''List VO roles as ['Role=<r>', ...]'''
        return S_OK(sorted(self._list_roles(vo)))

    def admListUsersWithRole(self, vo, group, role):
        '''List users (as [{DN, mail, ...}]) holding the given role.

        group == voNameInVOMS == '/<vo>'; role == 'Role=<r>' from
        admListRoles. An entry holds it iff voms-style role string
        '/<vo>/<role>' is in its IAM 'Roles' list.
        '''
        users, err = self._users(vo)
        if users is None:
            return err
        target = '%s/%s' % (group, role)  # '/<vo>/Role=<r>'
        members = []
        for dn, entry in users.items():
            if target in entry.get('Roles', []):
                u = {'DN': dn}
                if entry.get('mail'):
                    u['mail'] = entry['mail']
                members.append(u)
        return S_OK(members)
